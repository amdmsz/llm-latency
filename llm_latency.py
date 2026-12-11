#!/usr/bin/env python3
"""llm-latency: measure time to first token, total latency, output speed, SSE chunk cadence
and success rate of any OpenAI Chat Completions, OpenAI Responses, or Anthropic Messages endpoint.

Standard library only. Python 3.9+.

    export LLM_API_KEY=sk-...
    python3 llm_latency.py --base-url https://api.openai.com/v1 --model gpt-6.2-sol -n 20
    python3 llm_latency.py --api responses --base-url https://byesu.com/v1 --model gpt-6.2-sol --detect-fake-stream --compare-baseline
    python3 llm_latency.py --api anthropic --base-url https://api.anthropic.com --model claude-opus-5-5 -n 20

What is measured, per request, from the client:
  ttft     seconds from sending the request to the first streamed content token
           (for reasoning models this includes thinking time unless --count-reasoning is set)
  total    seconds from sending the request to the end of the stream
  tps      output tokens / generation time. Tokens come from the usage block when the server
           sends one, otherwise they are estimated from characters (marked with ~). For
           reasoning models the clock and the token count are matched: either reasoning tokens
           are subtracted (when the server reports them) or the clock starts at the first
           streamed reasoning token. Each result records which of these was used in tps_basis
  cadence  inter-chunk SSE arrival gaps (p50/max ms, <5ms burst ratio) and stream_verdict
           (genuine_sse, suspect_buffered, or single_chunk) to spot fake-streaming proxies
  ok       HTTP 2xx, at least one content token, and a clean end of stream
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import csv
import http.client
import json
import os
import re
import ssl
import sys
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass
from typing import Optional
from urllib.parse import urlparse

__version__ = "0.4.0"
DEFAULT_PROMPT = "Write a 200-word explanation of how a hash table handles collisions."
DEFAULT_BASELINE_URL = "https://byesu.com/benchmarks/latest.json"


@dataclass
class Result:
    model: str
    ok: bool
    status: int = 0
    ttft: Optional[float] = None
    total: Optional[float] = None
    output_tokens: Optional[int] = None
    tokens_estimated: bool = False
    tps: Optional[float] = None
    # What tps measures. Rows with different bases are not directly comparable.
    #   visible            visible tokens / visible stream (reported reasoning tokens subtracted)
    #   all_output         all output tokens, reasoning included / time from generation start
    #   no_reasoning_info  no reasoning signal at all: right for non-reasoning models, too high if
    #                      the server hides reasoning and does not report reasoning tokens
    #   estimated          tokens estimated from streamed characters
    tps_basis: str = ""
    error: str = ""
    chunk_count: int = 0
    p50_chunk_gap_ms: Optional[float] = None
    max_chunk_gap_ms: Optional[float] = None
    burst_ratio: Optional[float] = None
    stream_verdict: str = ""


def build_request(api: str, base_url: str, model: str, prompt: str, max_tokens: int, key: str):
    """Return (path, headers, body) for one streaming request."""
    u = urlparse(base_url)
    prefix = u.path.rstrip("/")
    headers = {"Content-Type": "application/json", "Accept": "text/event-stream",
               "User-Agent": f"llm-latency/{__version__}"}
    if api == "anthropic":
        path = prefix + ("/messages" if prefix.endswith("/v1") else "/v1/messages")
        headers.update({"x-api-key": key, "anthropic-version": "2023-06-01"})
        body = {"model": model, "max_tokens": max_tokens, "stream": True,
                "messages": [{"role": "user", "content": prompt}]}
    elif api == "responses":
        path = prefix + "/responses"
        headers["Authorization"] = f"Bearer {key}"
        body = {"model": model, "input": prompt, "max_output_tokens": max_tokens, "stream": True}
    else:
        path = prefix + "/chat/completions"
        headers["Authorization"] = f"Bearer {key}"
        body = {"model": model, "max_completion_tokens": max_tokens, "stream": True,
                "stream_options": {"include_usage": True},
                "messages": [{"role": "user", "content": prompt}]}
    return path, headers, json.dumps(body).encode()


def parse_event(api: str, data: dict, count_reasoning: bool):
    """Return (content_text, output_tokens_or_None, error_or_None, reasoning_seen, reasoning_tokens_or_None)."""
    if api == "anthropic":
        t = data.get("type")
        if t == "error":
            return "", None, json.dumps(data.get("error", data))[:200], False, None
        if t == "content_block_delta":
            d = data.get("delta", {})
            if d.get("type") == "text_delta":
                return d.get("text", ""), None, None, False, None
            if d.get("type") in ("thinking_delta", "signature_delta"):
                return (d.get("thinking", "") if count_reasoning else ""), None, None, True, None
        if t == "message_start" or (t == "content_block_start"
                                    and (data.get("content_block") or {}).get("type") in ("thinking", "redacted_thinking")):
            # Generation starts at message_start. Thinking can be hidden entirely while its tokens are
            # still counted in output_tokens, so the speed clock starts here, not at the first visible token.
            return "", None, None, True, None
        if t == "message_delta":
            return "", (data.get("usage") or {}).get("output_tokens"), None, False, None
        return "", None, None, False, None

    if api == "responses":
        t = data.get("type")
        if t in ("error", "response.failed"):
            err_obj = (data.get("response") or {}).get("error") if t == "response.failed" else None
            if not err_obj:
                err_obj = data.get("error") or data.get("message") or data
            msg = err_obj if isinstance(err_obj, str) else json.dumps(err_obj)
            return "", None, msg[:200], False, None
        if not t and data.get("error"):
            return "", None, json.dumps(data["error"])[:200], False, None
        if t == "response.output_text.delta":
            return data.get("delta") or "", None, None, False, None
        if t in ("response.reasoning_summary_text.delta", "response.reasoning_text.delta"):
            delta_txt = data.get("delta") or ""
            return (delta_txt if count_reasoning else ""), None, None, True, None
        if t == "response.completed":
            resp_obj = data.get("response") or {}
            usage = resp_obj.get("usage") or data.get("usage") or {}
            details = usage.get("output_tokens_details") or {}
            return "", usage.get("output_tokens"), None, False, details.get("reasoning_tokens")
        return "", None, None, False, None

    if data.get("error"):
        return "", None, json.dumps(data["error"])[:200], False, None
    text, reasoning = "", False
    for ch in data.get("choices") or []:
        d = ch.get("delta") or {}
        text += d.get("content") or ""
        r = d.get("reasoning_content") or d.get("reasoning") or ""
        if r:
            reasoning = True
            if count_reasoning:
                text += r
    usage = data.get("usage") or {}
    details = usage.get("completion_tokens_details") or {}
    return text, usage.get("completion_tokens"), None, reasoning, details.get("reasoning_tokens")


def quantile(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def classify_stream_cadence(chunk_times: list[float], ttft: Optional[float]):
    """Classify SSE content-chunk timestamps into cadence metrics and a streaming verdict."""
    k = len(chunk_times)
    if k == 0:
        return 0, None, None, None, ""
    if k == 1:
        return 1, None, None, None, "single_chunk"
    p50_gap, max_gap, b_ratio, raw_burst = None, None, None, 0.0
    if k >= 4:
        gaps = [(chunk_times[i] - chunk_times[i - 1]) * 1000.0 for i in range(1, k)]
        p50_gap = round(quantile(gaps, 0.5), 2)
        max_gap = round(max(gaps), 2)
        raw_burst = sum(1 for g in gaps if g < 5.0) / len(gaps)
        b_ratio = round(raw_burst, 3)
    if (
        k >= 6
        and ttft is not None
        and ttft >= 0.8
        and (chunk_times[-1] - chunk_times[0]) < 0.08
        and raw_burst >= 0.8
    ):
        verdict = "suspect_buffered"
    else:
        verdict = "genuine_sse"
    return k, p50_gap, max_gap, b_ratio, verdict


def one_request(api, base_url, model, prompt, max_tokens, key, timeout, count_reasoning, insecure=False) -> Result:
    u = urlparse(base_url)
    path, headers, body = build_request(api, base_url, model, prompt, max_tokens, key)
    r = Result(model=model, ok=False)
    conn = None
    t0 = time.perf_counter()
    try:
        if u.scheme == "https":
            ctx = ssl._create_unverified_context() if insecure else ssl.create_default_context()
            conn = http.client.HTTPSConnection(u.netloc, timeout=timeout, context=ctx)
        else:
            conn = http.client.HTTPConnection(u.netloc, timeout=timeout)
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        r.status = resp.status
        if resp.status // 100 != 2:
            r.total = time.perf_counter() - t0
            r.error = resp.read(400).decode("utf-8", "replace").replace("\n", " ")
            return r
        chars, done = 0, False
        first_any, reasoning_tokens, reasoning_seen = None, None, False
        chunk_times: list[float] = []
        for raw in resp:
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            payload = line[5:].strip()
            if payload == "[DONE]":
                done = True
                break
            try:
                data = json.loads(payload)
            except ValueError:
                continue
            text, tokens, err, reasoning, rtok = parse_event(api, data, count_reasoning)
            if err:
                r.error = err
                break
            now_rel = time.perf_counter() - t0
            reasoning_seen = reasoning_seen or reasoning
            if (text or reasoning) and first_any is None:
                first_any = now_rel
            if rtok is not None:
                reasoning_tokens = rtok
            if text:
                if r.ttft is None:
                    r.ttft = now_rel
                chunk_times.append(now_rel)
                chars += len(text)
            if tokens is not None:
                r.output_tokens = tokens
            if api == "anthropic" and data.get("type") == "message_stop":
                done = True
                break
            if api == "responses" and data.get("type") == "response.completed":
                done = True
                break
        r.total = time.perf_counter() - t0
        (
            r.chunk_count,
            r.p50_chunk_gap_ms,
            r.max_chunk_gap_ms,
            r.burst_ratio,
            r.stream_verdict,
        ) = classify_stream_cadence(chunk_times, r.ttft)
        if r.error:
            return r
        if r.ttft is None:
            r.error = "stream ended without content"
            return r
        if not done:
            r.error = "stream ended without a terminator"
            return r
        if r.output_tokens is None:
            r.output_tokens, r.tokens_estimated = max(1, round(chars / 4)), True
        # Match the token count to the clock. If the server reports reasoning tokens, count only
        # visible tokens over the visible stream; otherwise, if reasoning was streamed, start the
        # clock at the first reasoning token so hidden-then-visible output is not overstated.
        speed_tokens, start = r.output_tokens, r.ttft
        if r.tokens_estimated:
            r.tps_basis = "estimated"
        elif reasoning_tokens and not count_reasoning:
            speed_tokens = max(0, r.output_tokens - reasoning_tokens)
            r.tps_basis = "visible"
        elif reasoning_seen or reasoning_tokens:
            start = first_any
            r.tps_basis = "all_output"
        else:
            r.tps_basis = "no_reasoning_info"
        gen = r.total - start
        r.tps = speed_tokens / gen if gen > 0.05 and speed_tokens > 0 else None
        r.ok = True
        return r
    except Exception as e:  # timeouts, resets, TLS errors: all count as failures
        r.total = time.perf_counter() - t0
        r.error = f"{type(e).__name__}: {e}"[:200]
        return r
    finally:
        if conn is not None:
            conn.close()


def summarize(results):
    ok = [r for r in results if r.ok]

    def q(vals, p):
        v = quantile(vals, p)
        return None if v is None else round(v, 3)

    ttft = [r.ttft for r in ok]
    total = [r.total for r in ok]
    tps = [r.tps for r in ok if r.tps]
    gaps = [r.p50_chunk_gap_ms for r in ok if r.p50_chunk_gap_ms is not None]
    bursts = [r.burst_ratio for r in ok if r.burst_ratio is not None]
    verdicts = sorted({r.stream_verdict for r in ok if r.stream_verdict})
    return {
        "model": results[0].model if results else "",
        "requests": len(results),
        "success_rate": round(100.0 * len(ok) / len(results), 2) if results else None,
        "ttft_p50_s": q(ttft, 0.5), "ttft_p95_s": q(ttft, 0.95),
        "total_p50_s": q(total, 0.5), "total_p95_s": q(total, 0.95),
        "tps_p50": None if not tps else round(quantile(tps, 0.5), 1),
        "tokens_estimated": any(r.tokens_estimated for r in ok),
        "tps_basis": "+".join(sorted({r.tps_basis for r in ok if r.tps_basis})) or None,
        "p50_chunk_gap_ms": None if not gaps else round(quantile(gaps, 0.5), 2),
        "burst_ratio_p50": None if not bursts else round(quantile(bursts, 0.5), 3),
        "suspect_buffered_requests": sum(1 for r in ok if r.stream_verdict == "suspect_buffered"),
        "stream_verdict": "+".join(verdicts) or None,
        "errors": sorted({(r.error or f"HTTP {r.status}")[:80] for r in results if not r.ok}),
    }


def _normalize_model_id(name: str) -> str:
    m = (name or "").strip().lower()
    if "/" in m:
        m = m.rsplit("/", 1)[-1]
    if m.startswith("claude-"):
        m = re.sub(r"(\d)\.(\d)", r"\1-\2", m)
    m = re.sub(r"-\d{4}-\d{2}-\d{2}$", "", m)
    m = re.sub(r"-\d{4}(\d{4})?$", "", m)
    return m


def fetch_baseline(url: str = DEFAULT_BASELINE_URL, timeout: float = 5.0, insecure: bool = False) -> dict:
    """Fetch public CC BY 4.0 benchmark JSON over HTTP(S) with a 5s timeout (or load local file)."""
    if not url.startswith(("http://", "https://")) and os.path.isfile(url):
        with open(url, encoding="utf-8") as fh:
            return json.load(fh)
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": f"llm-latency/{__version__}"},
    )
    ctx = None
    if url.startswith("https://"):
        ctx = ssl._create_unverified_context() if insecure else ssl.create_default_context()
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def compare_with_baseline(summary_row: dict, baseline_data: dict) -> dict:
    """Compare a measured summary row against the 46-model production baseline JSON."""
    model = str(summary_row.get("model") or "")
    entries = []
    if isinstance(baseline_data, dict):
        entries = baseline_data.get("models") or baseline_data.get("text") or []
    elif isinstance(baseline_data, list):
        entries = baseline_data

    week = baseline_data.get("week") or baseline_data.get("period") if isinstance(baseline_data, dict) else None
    matched_entry = None
    model_low = model.lower()
    for item in entries:
        if isinstance(item, dict) and str(item.get("model") or "").lower() == model_low:
            matched_entry = item
            break
    if matched_entry is None:
        norm_target = _normalize_model_id(model)
        for item in entries:
            if isinstance(item, dict) and _normalize_model_id(str(item.get("model") or "")) == norm_target:
                matched_entry = item
                break

    if matched_entry is None:
        return {
            "model": model,
            "matched": False,
            "baseline_model": None,
            "week": week,
            "line": f"{model}: not present in baseline ({len(entries)} models)",
        }

    def _pick(d, *keys):
        for k in keys:
            if d.get(k) is not None:
                return float(d[k])
        return None

    meas_p50 = _pick(summary_row, "ttft_p50_s", "ttft_p50")
    meas_p95 = _pick(summary_row, "ttft_p95_s", "ttft_p95")
    meas_tps = _pick(summary_row, "tps_p50", "output_tokens_per_s", "tps")

    base_p50 = _pick(matched_entry, "ttft_p50_s", "ttft_p50")
    base_p95 = _pick(matched_entry, "ttft_p95_s", "ttft_p95")
    base_tps = _pick(matched_entry, "output_tokens_per_s", "tps_p50", "tps")
    base_sr = _pick(matched_entry, "success_rate")

    def _delta(meas, base, digits=3):
        if meas is None or base is None:
            return None, None
        diff = round(meas - base, digits)
        pct = round(100.0 * (meas - base) / base, 1) if base > 0 else None
        return diff, pct

    d_p50, pct_p50 = _delta(meas_p50, base_p50, 3)
    d_p95, pct_p95 = _delta(meas_p95, base_p95, 3)
    d_tps, pct_tps = _delta(meas_tps, base_tps, 1)

    def _fmt_pair(label, meas, base, diff, pct, unit):
        if meas is None or base is None:
            m_s = "-" if meas is None else f"{meas}{unit}"
            b_s = "-" if base is None else f"{base}{unit}"
            return f"{label} {m_s} vs {b_s}"
        sign = "+" if diff >= 0 else ""
        pct_s = f" / {sign}{pct}%" if pct is not None else ""
        return f"{label} {meas:.2f}{unit} vs {base:.2f}{unit} ({sign}{diff}{unit}{pct_s})"

    parts = [
        _fmt_pair("ttft p50", meas_p50, base_p50, d_p50, pct_p50, "s"),
        _fmt_pair("ttft p95", meas_p95, base_p95, d_p95, pct_p95, "s"),
        _fmt_pair("tok/s", meas_tps, base_tps, d_tps, pct_tps, ""),
    ]
    base_name = matched_entry.get("model") or model
    label = f"{model}" if base_name == model else f"{model} (baseline: {base_name})"
    line = f"{label}: " + " | ".join(parts)

    return {
        "model": model,
        "matched": True,
        "baseline_model": base_name,
        "week": week,
        "measured": {"ttft_p50_s": meas_p50, "ttft_p95_s": meas_p95, "tps_p50": meas_tps},
        "baseline": {
            "ttft_p50_s": base_p50,
            "ttft_p95_s": base_p95,
            "tps_p50": base_tps,
            "success_rate": base_sr,
        },
        "delta": {
            "ttft_p50_s": d_p50,
            "ttft_p50_pct": pct_p50,
            "ttft_p95_s": d_p95,
            "ttft_p95_pct": pct_p95,
            "tps_p50": d_tps,
            "tps_p50_pct": pct_tps,
        },
        "line": line,
    }


def run(api, base_url, model, prompt, max_tokens, key, n, concurrency, timeout, count_reasoning,
        insecure=False, warmup=0, progress=None):
    args = (api, base_url, model, prompt, max_tokens, key, timeout, count_reasoning, insecure)
    for _ in range(warmup):
        one_request(*args)
    results = []
    with cf.ThreadPoolExecutor(max_workers=concurrency) as pool:
        for r in pool.map(lambda _: one_request(*args), range(n)):
            results.append(r)
            if progress:
                progress(r)
    return results


def fmt(v, suffix=""):
    return "-" if v is None else f"{v}{suffix}"


def build_cache_probe_prefix(nonce: str, clauses: int = 60) -> str:
    """Build a deterministic ~2,400-token technical specification prefix scoped to a per-run nonce."""
    lines = [
        f"Technical Protocol Specification Corpus [Probe Nonce: {nonce}]",
        "All clauses below define immutable state-machine invariants for multi-turn cache verification.",
    ]
    for idx in range(1, clauses + 1):
        lines.append(
            f"Clause {idx:03d} (run={nonce}): Distributed consensus replication requires monotonic "
            f"epoch counters, quorum commit certificates, deterministic lease heartbeat bounds, "
            f"cryptographic Merkle state digests, and idempotent client sequence tracking across "
            f"partition recovery window #{idx * 17}."
        )
    return "\n".join(lines)


def build_cache_verify_request(
    api: str,
    base_url: str,
    model: str,
    prefix: str,
    turn_index: int,
    max_tokens: int,
    key: str,
):
    """Build (path, headers, raw_body) for Turn 1 (cache write) or Turn 2 (cache read)."""
    u = urlparse(base_url)
    url_prefix = u.path.rstrip("/")
    headers = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "User-Agent": f"llm-latency/{__version__}",
    }
    user_turn_prompt = f"Verification turn {turn_index}: confirm Clause 001 with OK-{turn_index}."
    if api == "anthropic":
        path = url_prefix + ("/messages" if url_prefix.endswith("/v1") else "/v1/messages")
        headers.update({"x-api-key": key, "anthropic-version": "2023-06-01"})
        body = {
            "model": model,
            "max_tokens": max_tokens,
            "stream": True,
            "system": [
                {
                    "type": "text",
                    "text": prefix,
                    "cache_control": {"type": "ephemeral"},
                }
            ],
            "messages": [{"role": "user", "content": user_turn_prompt}],
        }
    elif api == "responses":
        path = url_prefix + "/responses"
        headers["Authorization"] = f"Bearer {key}"
        body = {
            "model": model,
            "max_output_tokens": max_tokens,
            "stream": True,
            "input": [
                {"role": "system", "content": prefix},
                {"role": "user", "content": user_turn_prompt},
            ],
        }
    else:
        path = url_prefix + "/chat/completions"
        headers["Authorization"] = f"Bearer {key}"
        body = {
            "model": model,
            "max_completion_tokens": max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
            "messages": [
                {"role": "system", "content": prefix},
                {"role": "user", "content": user_turn_prompt},
            ],
        }
    return path, headers, json.dumps(body).encode()


def extract_cache_counters(api: str, usage_blocks: list[dict]) -> dict:
    """Extract Anthropic or OpenAI prompt-cache token counters from collected usage blocks."""
    cache_write = 0
    cache_read = 0
    openai_cached = 0
    input_tokens = 0

    for u in usage_blocks:
        if not isinstance(u, dict):
            continue
        if u.get("cache_creation_input_tokens") is not None:
            cache_write = max(cache_write, int(u.get("cache_creation_input_tokens") or 0))
        if u.get("cache_read_input_tokens") is not None:
            cache_read = max(cache_read, int(u.get("cache_read_input_tokens") or 0))
        pt_details = u.get("prompt_tokens_details")
        if isinstance(pt_details, dict) and pt_details.get("cached_tokens") is not None:
            openai_cached = max(openai_cached, int(pt_details.get("cached_tokens") or 0))
        in_details = u.get("input_tokens_details")
        if isinstance(in_details, dict) and in_details.get("cached_tokens") is not None:
            openai_cached = max(openai_cached, int(in_details.get("cached_tokens") or 0))
        if u.get("cached_tokens") is not None:
            openai_cached = max(openai_cached, int(u.get("cached_tokens") or 0))
        for k in ("input_tokens", "prompt_tokens"):
            if u.get(k) is not None:
                input_tokens = max(input_tokens, int(u.get(k) or 0))

    cached_tokens = cache_read if api == "anthropic" and cache_read > 0 else max(cache_read, openai_cached)
    return {
        "input_tokens": input_tokens,
        "cache_creation_input_tokens": cache_write,
        "cache_read_input_tokens": cache_read,
        "cached_tokens": cached_tokens,
    }


def _execute_cache_probe_turn(
    api: str,
    base_url: str,
    path: str,
    headers: dict,
    raw_body: bytes,
    timeout: float,
    count_reasoning: bool,
    insecure: bool,
) -> dict:
    u = urlparse(base_url)
    conn = None
    t0 = time.perf_counter()
    ttft_s: Optional[float] = None
    usage_blocks: list[dict] = []
    error = ""
    status = 0
    done = False
    try:
        if u.scheme == "https":
            ctx = ssl._create_unverified_context() if insecure else ssl.create_default_context()
            conn = http.client.HTTPSConnection(u.netloc, timeout=timeout, context=ctx)
        else:
            conn = http.client.HTTPConnection(u.netloc, timeout=timeout)
        conn.request("POST", path, body=raw_body, headers=headers)
        resp = conn.getresponse()
        status = resp.status
        if status // 100 != 2:
            err_txt = resp.read(400).decode("utf-8", "replace").replace("\n", " ")
            return {
                "ok": False,
                "status": status,
                "ttft_s": None,
                "total_s": time.perf_counter() - t0,
                "usage_blocks": [],
                "error": err_txt or f"HTTP {status}",
            }

        ctype = (resp.getheader("Content-Type") or "").lower()
        if "application/json" in ctype and "text/event-stream" not in ctype:
            raw_json = resp.read().decode("utf-8", "replace")
            elapsed = time.perf_counter() - t0
            parsed = json.loads(raw_json)
            if isinstance(parsed.get("usage"), dict):
                usage_blocks.append(parsed["usage"])
            return {
                "ok": True,
                "status": status,
                "ttft_s": elapsed,
                "total_s": elapsed,
                "usage_blocks": usage_blocks,
                "error": "",
            }

        for raw in resp:
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            payload = line[5:].strip()
            if payload == "[DONE]":
                done = True
                break
            try:
                data = json.loads(payload)
            except ValueError:
                continue
            if isinstance(data.get("usage"), dict):
                usage_blocks.append(data["usage"])
            if isinstance((data.get("message") or {}).get("usage"), dict):
                usage_blocks.append(data["message"]["usage"])
            if isinstance((data.get("response") or {}).get("usage"), dict):
                usage_blocks.append(data["response"]["usage"])

            text, _, err_msg, _, _ = parse_event(api, data, count_reasoning)
            if err_msg:
                error = err_msg
                break
            now_rel = time.perf_counter() - t0
            if text and ttft_s is None:
                ttft_s = now_rel
            if api == "anthropic" and data.get("type") == "message_stop":
                done = True
                break
            if api == "responses" and data.get("type") == "response.completed":
                done = True
                break

        total_s = time.perf_counter() - t0
        if not error and ttft_s is None:
            error = "stream ended without content"
        elif not error and not done:
            error = "stream ended without a terminator"
        return {
            "ok": not bool(error),
            "status": status,
            "ttft_s": ttft_s,
            "total_s": total_s,
            "usage_blocks": usage_blocks,
            "error": error,
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": status,
            "ttft_s": ttft_s,
            "total_s": time.perf_counter() - t0,
            "usage_blocks": usage_blocks,
            "error": f"{type(exc).__name__}: {exc}"[:200],
        }
    finally:
        if conn is not None:
            conn.close()


def verify_prompt_cache(
    api: str,
    base_url: str,
    model: str,
    key: str,
    timeout: float = 120.0,
    max_tokens: int = 32,
    count_reasoning: bool = False,
    insecure: bool = False,
    nonce: Optional[str] = None,
    requester=None,
) -> dict:
    """Execute a 2-turn (~2,400-token nonced prefix) probe to verify stateful prompt caching."""
    run_nonce = nonce or uuid.uuid4().hex[:12]
    prefix = build_cache_probe_prefix(run_nonce)
    approx_prefix_tokens = max(2048, round(len(prefix) / 4.7))

    turn_records = []
    for turn_idx in (1, 2):
        path, headers, raw_body = build_cache_verify_request(
            api, base_url, model, prefix, turn_idx, max_tokens, key
        )
        if requester is not None:
            sim = requester(turn_idx, path, headers, json.loads(raw_body.decode()))
            usage_field = sim.get("usage_blocks")
            if usage_field is None:
                u_single = sim.get("usage")
                usage_field = [u_single] if isinstance(u_single, dict) else []
            rec = {
                "ok": bool(sim.get("ok", True)),
                "status": int(sim.get("status", 200)),
                "ttft_s": sim.get("ttft_s"),
                "total_s": sim.get("total_s"),
                "usage_blocks": usage_field,
                "error": str(sim.get("error") or ""),
            }
        else:
            rec = _execute_cache_probe_turn(
                api, base_url, path, headers, raw_body, timeout, count_reasoning, insecure
            )
        turn_records.append(rec)

    t1, t2 = turn_records[0], turn_records[1]
    c1 = extract_cache_counters(api, t1["usage_blocks"])
    c2 = extract_cache_counters(api, t2["usage_blocks"])

    both_ok = bool(t1["ok"] and t2["ok"])
    cached_tokens = c2["cached_tokens"]
    cache_verdict = "verified_stateful_cache" if (both_ok and cached_tokens > 0) else "no_cache_counter"

    t1_ttft = None if t1["ttft_s"] is None else round(float(t1["ttft_s"]), 3)
    t2_ttft = None if t2["ttft_s"] is None else round(float(t2["ttft_s"]), 3)
    speedup = (
        round(float(t1["ttft_s"]) / float(t2["ttft_s"]), 2)
        if (t1["ttft_s"] is not None and t2["ttft_s"] is not None and float(t2["ttft_s"]) > 0)
        else None
    )

    err_parts = []
    if not t1["ok"]:
        err_parts.append(f"turn1: {t1['error'] or ('HTTP ' + str(t1['status']))}")
    if not t2["ok"]:
        err_parts.append(f"turn2: {t2['error'] or ('HTTP ' + str(t2['status']))}")

    return {
        "model": model,
        "api": api,
        "nonce": run_nonce,
        "approx_prefix_tokens": approx_prefix_tokens,
        "ok": both_ok,
        "cache_verdict": cache_verdict,
        "cached_tokens": cached_tokens,
        "cache_creation_input_tokens": max(c1["cache_creation_input_tokens"], c2["cache_creation_input_tokens"]),
        "cache_read_input_tokens": c2["cache_read_input_tokens"],
        "turn1_cached_tokens": c1["cached_tokens"],
        "turn1_ttft_s": t1_ttft,
        "turn2_ttft_s": t2_ttft,
        "ttft_speedup_x": speedup,
        "error": "; ".join(err_parts),
    }


def format_markdown_table(summaries: list[dict], detect_fake_stream: bool = False) -> str:
    """Render a copy-pasteable GitHub-Flavored Markdown benchmark table with attribution footer."""
    headers = ["Model", "Success", "TTFT p50", "TTFT p95", "tok/s p50"]
    align = ["---", "---:", "---:", "---:", "---:"]
    if detect_fake_stream:
        headers.extend(["Gap p50", "Burst<5ms", "Stream Verdict"])
        align.extend(["---:", "---:", "---"])

    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(align) + " |",
    ]
    for s in summaries:
        tps_cell = ("~" if s.get("tokens_estimated") else "") + fmt(s.get("tps_p50"))
        cells = [
            f"`{s.get('model', '')}`",
            fmt(s.get("success_rate"), "%"),
            fmt(s.get("ttft_p50_s"), "s"),
            fmt(s.get("ttft_p95_s"), "s"),
            tps_cell,
        ]
        if detect_fake_stream:
            b_pct = None if s.get("burst_ratio_p50") is None else round(s["burst_ratio_p50"] * 100.0, 1)
            verdict = s.get("stream_verdict")
            cells.extend(
                [
                    fmt(s.get("p50_chunk_gap_ms"), "ms"),
                    fmt(b_pct, "%"),
                    f"`{verdict}`" if verdict else "-",
                ]
            )
        lines.append("| " + " | ".join(cells) + " |")

    lines.append("")
    lines.append(
        "_Measured with [llm-latency](https://github.com/amdmsz/llm-latency) · "
        "Weekly 46-model production baseline (CC BY 4.0): [byesu.com/benchmarks](https://byesu.com/benchmarks)_"
    )
    return "\n".join(lines)


def print_cache_verifications(verifications: list[dict], out=None, markdown: bool = False):
    if out is None:
        out = sys.stdout
    if markdown:
        print("\n| Model | Cache Verdict | Cached Tokens | Turn 1 TTFT | Turn 2 TTFT | TTFT Speedup |", file=out)
        print("| --- | --- | ---: | ---: | ---: | ---: |", file=out)
        for v in verifications:
            print(
                f"| `{v['model']}` | `{v['cache_verdict']}` | {v['cached_tokens']} | "
                f"{fmt(v['turn1_ttft_s'], 's')} | {fmt(v['turn2_ttft_s'], 's')} | "
                f"{fmt(v['ttft_speedup_x'], 'x')} |",
                file=out,
            )
        return
    print("\nPrompt cache verification (~2,400-token nonced prefix, Turn 1 write -> Turn 2 read):", file=out)
    for v in verifications:
        extra = f" | error={v['error']}" if v.get("error") else ""
        print(
            f"  {v['model']}: verdict={v['cache_verdict']} | cached_tokens={v['cached_tokens']} | "
            f"turn1_ttft={fmt(v['turn1_ttft_s'], 's')} -> turn2_ttft={fmt(v['turn2_ttft_s'], 's')} "
            f"({fmt(v['ttft_speedup_x'], 'x')}){extra}",
            file=out,
        )


def print_table(rows, out=None, detect_fake_stream=False):
    if out is None:
        out = sys.stdout
    head = ["model", "n", "success", "ttft p50", "ttft p95", "total p50", "total p95", "tok/s p50", "tok/s basis"]
    if detect_fake_stream:
        head.extend(["gap p50", "burst<5ms", "stream"])
    table = [head]
    for s in rows:
        row = [
            s["model"], str(s["requests"]), fmt(s["success_rate"], "%"),
            fmt(s["ttft_p50_s"], " s"), fmt(s["ttft_p95_s"], " s"),
            fmt(s["total_p50_s"], " s"), fmt(s["total_p95_s"], " s"),
            ("~" if s["tokens_estimated"] else "") + fmt(s["tps_p50"]), fmt(s["tps_basis"]),
        ]
        if detect_fake_stream:
            b_pct = None if s.get("burst_ratio_p50") is None else round(s["burst_ratio_p50"] * 100.0, 1)
            row.extend([
                fmt(s.get("p50_chunk_gap_ms"), " ms"),
                fmt(b_pct, "%"),
                fmt(s.get("stream_verdict")),
            ])
        table.append(row)
    widths = [max(len(r[i]) for r in table) for i in range(len(head))]
    for i, r in enumerate(table):
        print("  ".join(c.ljust(widths[j]) if j == 0 else c.rjust(widths[j]) for j, c in enumerate(r)), file=out)
        if i == 0:
            print("  ".join("-" * w for w in widths), file=out)
    for s in rows:
        if detect_fake_stream and s.get("suspect_buffered_requests", 0) > 0:
            print(
                f"  {s['model']}: warning: {s['suspect_buffered_requests']}/{s['requests']} requests matched "
                f"suspect_buffered fake-stream pattern (ttft>=0.8s followed by <80ms burst dump)",
                file=out,
            )
        for e in s["errors"]:
            print(f"  {s['model']}: {e}", file=out)


def print_baseline_comparisons(comparisons, baseline_url, baseline_data, out=None):
    if out is None:
        out = sys.stdout
    week = baseline_data.get("week") or baseline_data.get("period") if isinstance(baseline_data, dict) else None
    header = f"\nBaseline delta vs {baseline_url}" + (f" (week {week}, CC BY 4.0):" if week else ":")
    print(header, file=out)
    for c in comparisons:
        print(f"  {c['line']}", file=out)


def main(argv=None):
    p = argparse.ArgumentParser(prog="llm-latency", description=__doc__.split("\n\n")[0])
    p.add_argument("--base-url", required=True, help="e.g. https://api.openai.com/v1 or https://api.anthropic.com")
    p.add_argument("--model", required=True, action="append", help="model id; repeat to compare several")
    p.add_argument("--api", choices=["openai", "responses", "anthropic"], default="openai",
                   help="wire format: openai (/chat/completions), responses (/responses), or anthropic (/v1/messages)")
    p.add_argument("--api-key", default=os.environ.get("LLM_API_KEY", ""), help="defaults to $LLM_API_KEY")
    p.add_argument("-n", "--requests", type=int, default=20, help="measured requests per model (default: 20)")
    p.add_argument("-c", "--concurrency", type=int, default=1, help="parallel requests (default: 1)")
    p.add_argument("--warmup", type=int, default=1, help="unmeasured requests before measuring (default: 1)")
    p.add_argument("--prompt", default=DEFAULT_PROMPT)
    p.add_argument("--prompt-file", help="read the prompt from a file")
    p.add_argument("--max-tokens", type=int, default=512)
    p.add_argument("--timeout", type=float, default=120.0, help="socket timeout in seconds (default: 120)")
    p.add_argument("--count-reasoning", action="store_true",
                   help="count streamed reasoning/thinking text as the first token")
    p.add_argument("--detect-fake-stream", action="store_true",
                   help="report SSE inter-chunk gap p50, <5ms burst ratio, and buffered fake-stream verdict")
    p.add_argument("--verify-cache", action="store_true",
                   help="run a 2-turn ~2,400-token nonced prefix probe to verify stateful prompt cache counters and TTFT speedup")
    p.add_argument("--markdown", action="store_true",
                   help="render results as a copy-pasteable GitHub-Flavored Markdown table")
    p.add_argument("--compare-baseline", nargs="?", const=DEFAULT_BASELINE_URL, default=None, metavar="URL",
                   help=f"compare against CC BY 4.0 production baseline JSON (default: {DEFAULT_BASELINE_URL})")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification (local testing only)")
    p.add_argument("--json", metavar="FILE", help="write summaries and per-request results as JSON")
    p.add_argument("--csv", metavar="FILE", help="write per-request results as CSV")
    p.add_argument("--version", action="version", version=__version__)
    a = p.parse_args(argv)
    if not a.api_key:
        p.error("no API key: pass --api-key or set LLM_API_KEY")
    if a.requests < 0 or (a.requests == 0 and not a.verify_cache):
        p.error("-n/--requests must be >= 1 (or 0 when used with --verify-cache)")
    if a.prompt_file:
        with open(a.prompt_file, encoding="utf-8") as pf:
            prompt = pf.read()
    else:
        prompt = a.prompt

    summaries, everything = [], []
    if a.requests > 0:
        for model in a.model:
            def tick(r):
                sys.stderr.write("." if r.ok else "x")
                sys.stderr.flush()
            sys.stderr.write(f"{model} ")
            res = run(a.api, a.base_url, model, prompt, a.max_tokens, a.api_key, a.requests, a.concurrency,
                      a.timeout, a.count_reasoning, a.insecure, a.warmup, tick)
            sys.stderr.write("\n")
            summaries.append(summarize(res))
            everything.extend(res)
        if a.markdown:
            print(format_markdown_table(summaries, detect_fake_stream=a.detect_fake_stream))
        else:
            print_table(summaries, detect_fake_stream=a.detect_fake_stream)

    cache_verifications = None
    if a.verify_cache:
        cache_verifications = [
            verify_prompt_cache(
                a.api,
                a.base_url,
                model,
                a.api_key,
                timeout=a.timeout,
                max_tokens=min(64, max(16, a.max_tokens)),
                count_reasoning=a.count_reasoning,
                insecure=a.insecure,
            )
            for model in a.model
        ]
        print_cache_verifications(cache_verifications, markdown=a.markdown)

    comparisons = None
    if a.compare_baseline and summaries:
        try:
            baseline_data = fetch_baseline(a.compare_baseline, timeout=5.0, insecure=a.insecure)
            comparisons = [compare_with_baseline(s, baseline_data) for s in summaries]
            print_baseline_comparisons(comparisons, a.compare_baseline, baseline_data)
        except Exception as e:
            print(f"  baseline fetch warning ({a.compare_baseline}): {type(e).__name__}: {e}", file=sys.stderr)

    if a.json:
        payload = {
            "base_url": a.base_url,
            "api": a.api,
            "concurrency": a.concurrency,
            "max_tokens": a.max_tokens,
            "summaries": summaries,
            "results": [asdict(r) for r in everything],
        }
        if comparisons is not None:
            payload["baseline_comparisons"] = comparisons
        if cache_verifications is not None:
            payload["cache_verifications"] = cache_verifications
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=1)
    if a.csv and everything:
        with open(a.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(asdict(everything[0]).keys()))
            w.writeheader()
            w.writerows(asdict(r) for r in everything)
    bench_ok = all(s["success_rate"] == 100.0 for s in summaries) if summaries else True
    cache_ok = all(c["ok"] for c in cache_verifications) if cache_verifications else True
    return 0 if (bench_ok and cache_ok) else 1


if __name__ == "__main__":
    sys.exit(main())

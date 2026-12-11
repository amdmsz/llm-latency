"""Tests run against a local mock server; no network and no API key needed.

    python3 -m unittest discover -s tests -v
"""
import io
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import llm_latency as L  # noqa: E402

FIRST_DELAY = 0.15
CHUNK_DELAY = 0.02
CHUNKS = 10

MOCK_BASELINE = {
    "week": "2026-11-23 -> 2026-11-29",
    "license": "https://creativecommons.org/licenses/by/4.0/",
    "models": [
        {
            "model": "gpt-6.2-sol",
            "provider": "OpenAI",
            "kind": "text",
            "success_rate": 97.64,
            "ttft_p50_s": 6.32,
            "ttft_p95_s": 34.56,
            "output_tokens_per_s": 46.6,
        },
        {
            "model": "claude-opus-5-5",
            "provider": "Anthropic",
            "kind": "text",
            "success_rate": 99.99,
            "ttft_p50_s": 1.93,
            "ttft_p95_s": 5.32,
            "output_tokens_per_s": 139.9,
        },
    ],
}


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *a):
        pass

    def _sse(self, obj=None, raw=None, event=None):
        if event:
            self.wfile.write(f"event: {event}\n".encode())
        self.wfile.write(b"data: " + (raw or json.dumps(obj).encode()) + b"\n\n")
        self.wfile.flush()

    def do_GET(self):
        if self.path == "/benchmarks/latest.json":
            payload = json.dumps(MOCK_BASELINE).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        self.send_response(404)
        self.end_headers()

    def _extract_prefix(self, body: dict) -> str:
        sys_field = body.get("system")
        if isinstance(sys_field, list) and sys_field and isinstance(sys_field[0], dict):
            return str(sys_field[0].get("text") or "")
        msgs = body.get("messages")
        if isinstance(msgs, list) and msgs and isinstance(msgs[0], dict) and msgs[0].get("role") == "system":
            return str(msgs[0].get("content") or "")
        inp = body.get("input")
        if isinstance(inp, list) and inp and isinstance(inp[0], dict) and inp[0].get("role") == "system":
            return str(inp[0].get("content") or "")
        return ""

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = body["model"]
        self.server.seen.append((self.path, dict(self.headers), body))
        if model == "broken":
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"upstream exploded"}}')
            return

        # Non-streaming JSON probes (--verify-signature on /v1/messages, --verify-schema on /responses or /chat/completions)
        if not body.get("stream", False):
            valid_sig = "EqQBCgIYAhIMCryptographicAnthropicSignatureBlockForTwoTurnAudit0123456789abcdefXYZ"
            if self.path.endswith("/messages") and isinstance(body.get("thinking"), dict):
                msgs = body.get("messages") or []
                if len(msgs) >= 3 and model != "stripped-sig-proxy":
                    asst_blocks = msgs[1].get("content") if isinstance(msgs[1], dict) else []
                    sent_sig = ""
                    if isinstance(asst_blocks, list):
                        for blk in asst_blocks:
                            if isinstance(blk, dict) and blk.get("type") == "thinking":
                                sent_sig = str(blk.get("signature") or "")
                                break
                    if sent_sig != valid_sig:
                        err_payload = json.dumps({
                            "type": "error",
                            "error": {"type": "invalid_request_error", "message": "Invalid signature in thinking block"},
                        }).encode()
                        self.send_response(400)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(err_payload)))
                        self.end_headers()
                        self.wfile.write(err_payload)
                        return
                sig_out = "" if model == "nosig-proxy" else valid_sig
                resp_payload = json.dumps({
                    "id": "msg_sig_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [
                        {"type": "thinking", "thinking": "37 * 43 = 1591", "signature": sig_out},
                        {"type": "text", "text": "1591"},
                    ],
                    "usage": {"input_tokens": 28, "output_tokens": 64},
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp_payload)))
                self.end_headers()
                self.wfile.write(resp_payload)
                return

            schema_obj = {
                "service": "edge-gateway",
                "http_port": 8443,
                "coupon_code": None,
                "routing": {"tls_enabled": True, "fallback_region": None},
            }
            if model == "leaky-schema-proxy":
                schema_obj["unexpected_extra"] = "bad"
            schema_txt = json.dumps(schema_obj)
            if model == "fenced-schema-proxy":
                schema_txt = f"```json\n{schema_txt}\n```"
            if self.path.endswith("/responses"):
                resp_payload = json.dumps({
                    "id": "resp_schema_1",
                    "output_text": schema_txt,
                    "output": [{"type": "message", "content": [{"type": "output_text", "text": schema_txt}]}],
                    "usage": {"input_tokens": 60, "output_tokens": 32},
                }).encode()
            else:
                resp_payload = json.dumps({
                    "id": "chatcmpl_schema_1",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": schema_txt}}],
                    "usage": {"prompt_tokens": 60, "completion_tokens": 32},
                }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp_payload)))
            self.end_headers()
            self.wfile.write(resp_payload)
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        if model == "buffered-proxy":
            time.sleep(0.85)
            buf = []
            for _ in range(CHUNKS):
                buf.append(b"data: " + json.dumps({"choices": [{"delta": {"content": "word "}}]}).encode() + b"\n\n")
            buf.append(b"data: " + json.dumps({"choices": [], "usage": {"completion_tokens": 40}}).encode() + b"\n\n")
            buf.append(b"data: [DONE]\n\n")
            self.wfile.write(b"".join(buf))
            self.wfile.flush()
            return

        prefix = self._extract_prefix(body)
        is_large_prefix = len(prefix) >= 2000
        cache_hit = False
        if is_large_prefix and model != "nocache-proxy":
            key_sig = (self.path, model, prefix)
            if key_sig in self.server.cached_prefixes:
                cache_hit = True
            else:
                self.server.cached_prefixes.add(key_sig)

        delay = 0.03 if (is_large_prefix and cache_hit) else FIRST_DELAY
        time.sleep(delay)
        if self.path.endswith("/responses"):
            self._sse({"type": "response.created", "response": {"id": "resp_1"}}, event="response.created")
            if model == "resp-failed":
                self._sse(
                    {"type": "response.failed", "response": {"error": {"message": "responses quota hit"}}},
                    event="response.failed",
                )
                return
            if model == "resp-reasoner":
                self._sse(
                    {"type": "response.reasoning_summary_text.delta", "delta": "thinking step..."},
                    event="response.reasoning_summary_text.delta",
                )
                time.sleep(0.2)
            for _ in range(CHUNKS):
                self._sse(
                    {"type": "response.output_text.delta", "delta": "word "},
                    event="response.output_text.delta",
                )
                time.sleep(CHUNK_DELAY)
            usage = {
                "input_tokens": 2450 if is_large_prefix else 24,
                "input_tokens_details": {"cached_tokens": 2410 if cache_hit else 0},
                "output_tokens": 40,
                "output_tokens_details": {"reasoning_tokens": 0},
            }
            if model == "resp-reasoner":
                usage = {"output_tokens": 540, "output_tokens_details": {"reasoning_tokens": 500}}
            self._sse(
                {"type": "response.completed", "response": {"usage": usage}},
                event="response.completed",
            )
            return

        if self.path.endswith("/messages"):
            msg_usage = {"input_tokens": 40, "output_tokens": 1}
            if is_large_prefix and model != "nocache-proxy":
                msg_usage = {
                    "input_tokens": 40,
                    "cache_creation_input_tokens": 0 if cache_hit else 2410,
                    "cache_read_input_tokens": 2410 if cache_hit else 0,
                    "output_tokens": 1,
                }
            self._sse({"type": "message_start", "message": {"usage": msg_usage}}, event="message_start")
            if model == "silent-thinker":
                self._sse({"type": "content_block_start", "content_block": {"type": "thinking", "thinking": ""}})
                time.sleep(0.2)
            if model == "thinker":
                self._sse({"type": "content_block_delta", "delta": {"type": "thinking_delta", "thinking": "hmm"}})
                time.sleep(0.2)
            for _ in range(CHUNKS):
                self._sse({"type": "content_block_delta", "delta": {"type": "text_delta", "text": "word "}})
                time.sleep(CHUNK_DELAY)
            self._sse({"type": "message_delta", "usage": {"output_tokens": 40}})
            self._sse({"type": "message_stop"})
            return
        if model == "midstream-error":
            self._sse({"choices": [{"delta": {"content": "hi"}}]})
            self._sse({"error": {"message": "overloaded"}})
            return
        if model == "cut-off":
            self._sse({"choices": [{"delta": {"content": "hi"}}]})
            return
        for _ in range(CHUNKS):
            self._sse({"choices": [{"delta": {"content": "word "}}]})
            time.sleep(CHUNK_DELAY)
        if model == "reasoner":
            self._sse({"choices": [], "usage": {"completion_tokens": 1040, "completion_tokens_details": {"reasoning_tokens": 1000}}})
        elif model != "no-usage":
            chat_usage = {"completion_tokens": 40}
            if is_large_prefix:
                chat_usage["prompt_tokens"] = 2450
                chat_usage["prompt_tokens_details"] = {"cached_tokens": 2410 if cache_hit else 0}
            self._sse({"choices": [], "usage": chat_usage})
        self._sse(raw=b"[DONE]")


class PureOfflineUnitTests(unittest.TestCase):
    """Pure offline unit tests requiring zero loopback sockets."""

    def test_version_is_0_5_0(self):
        self.assertEqual(L.__version__, "0.5.0")
        root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root_dir, "pyproject.toml"), encoding="utf-8") as fh:
            pyproject_txt = fh.read()
        self.assertIn('version = "0.5.0"', pyproject_txt)
        for kw in (
            "ttft",
            "llm-benchmark",
            "fake-streaming",
            "prompt-caching",
            "thinking-signature",
            "llm-gateway",
            "openai-responses",
            "anthropic-messages",
            "model-verification",
        ):
            self.assertIn(f'"{kw}"', pyproject_txt)
        wf_path = os.path.join(root_dir, ".github", "workflows", "publish-pypi.yml")
        self.assertTrue(os.path.isfile(wf_path))
        with open(wf_path, encoding="utf-8") as fh:
            wf_txt = fh.read()
        self.assertIn("pypa/gh-action-pypi-publish@release/v1", wf_txt)
        self.assertIn("twine check dist/*", wf_txt)

    def test_format_markdown_table_base_and_fake_stream_columns(self):
        summaries = [
            {
                "model": "claude-opus-5-5",
                "requests": 20,
                "success_rate": 99.5,
                "ttft_p50_s": 1.88,
                "ttft_p95_s": 4.92,
                "tps_p50": 138.4,
                "tokens_estimated": False,
                "p50_chunk_gap_ms": 18.5,
                "burst_ratio_p50": 0.04,
                "stream_verdict": "genuine_sse",
            },
            {
                "model": "custom-proxy",
                "requests": 20,
                "success_rate": 95.0,
                "ttft_p50_s": 3.40,
                "ttft_p95_s": 5.10,
                "tps_p50": 62.0,
                "tokens_estimated": True,
                "p50_chunk_gap_ms": 0.9,
                "burst_ratio_p50": 0.95,
                "stream_verdict": "suspect_buffered",
            },
        ]
        md_basic = L.format_markdown_table(summaries, detect_fake_stream=False)
        self.assertIn("| Model | Success | TTFT p50 | TTFT p95 | tok/s p50 |", md_basic)
        self.assertNotIn("Stream Verdict", md_basic)
        self.assertIn("| `claude-opus-5-5` | 99.5% | 1.88s | 4.92s | 138.4 |", md_basic)
        self.assertIn("| `custom-proxy` | 95.0% | 3.4s | 5.1s | ~62.0 |", md_basic)
        self.assertIn("https://github.com/amdmsz/llm-latency", md_basic)
        self.assertIn("https://byesu.com/benchmarks", md_basic)

        md_stream = L.format_markdown_table(summaries, detect_fake_stream=True)
        self.assertIn(
            "| Model | Success | TTFT p50 | TTFT p95 | tok/s p50 | Gap p50 | Burst<5ms | Stream Verdict |",
            md_stream,
        )
        self.assertIn("`genuine_sse`", md_stream)
        self.assertIn("`suspect_buffered`", md_stream)
        self.assertIn("95.0%", md_stream)

    def test_verify_prompt_cache_offline_anthropic_openai_and_stateless(self):
        # 1) Anthropic /v1/messages with cache_control={"type": "ephemeral"}
        seen_calls = []

        def fake_anthropic_requester(turn_idx, path, headers, body):
            seen_calls.append((turn_idx, path, headers, body))
            if turn_idx == 1:
                return {
                    "ok": True,
                    "status": 200,
                    "ttft_s": 1.60,
                    "total_s": 1.85,
                    "usage": {"input_tokens": 36, "cache_creation_input_tokens": 2418, "cache_read_input_tokens": 0},
                }
            return {
                "ok": True,
                "status": 200,
                "ttft_s": 0.32,
                "total_s": 0.55,
                "usage": {"input_tokens": 36, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 2418},
            }

        res_anth = L.verify_prompt_cache(
            "anthropic",
            "https://byesu.com",
            "claude-opus-5-5",
            "sk-offline",
            nonce="unitnonce01",
            requester=fake_anthropic_requester,
        )
        self.assertEqual(len(seen_calls), 2)
        self.assertEqual(seen_calls[0][1], "/v1/messages")
        self.assertEqual(seen_calls[0][3]["system"][0]["cache_control"], {"type": "ephemeral"})
        # Identical prefix across Turn 1 & Turn 2, containing the per-run nonce
        self.assertEqual(seen_calls[0][3]["system"][0]["text"], seen_calls[1][3]["system"][0]["text"])
        self.assertIn("unitnonce01", seen_calls[0][3]["system"][0]["text"])
        self.assertGreaterEqual(res_anth["approx_prefix_tokens"], 2200)
        self.assertTrue(res_anth["ok"])
        self.assertEqual(res_anth["cache_verdict"], "verified_stateful_cache")
        self.assertEqual(res_anth["cache_creation_input_tokens"], 2418)
        self.assertEqual(res_anth["cache_read_input_tokens"], 2418)
        self.assertEqual(res_anth["cached_tokens"], 2418)
        self.assertEqual(res_anth["turn1_ttft_s"], 1.6)
        self.assertEqual(res_anth["turn2_ttft_s"], 0.32)
        self.assertEqual(res_anth["ttft_speedup_x"], 5.0)

        # 2) OpenAI /v1/responses automatic prefix caching
        def fake_responses_requester(turn_idx, path, headers, body):
            return {
                "ok": True,
                "status": 200,
                "ttft_s": 1.20 if turn_idx == 1 else 0.40,
                "total_s": 1.50,
                "usage": {
                    "input_tokens": 2440,
                    "input_tokens_details": {"cached_tokens": 0 if turn_idx == 1 else 2304},
                },
            }

        res_oai = L.verify_prompt_cache(
            "responses",
            "https://byesu.com/v1",
            "gpt-6.2-sol",
            "sk-offline",
            requester=fake_responses_requester,
        )
        self.assertEqual(res_oai["cache_verdict"], "verified_stateful_cache")
        self.assertEqual(res_oai["cached_tokens"], 2304)
        self.assertEqual(res_oai["ttft_speedup_x"], 3.0)

        # 3) Proxy stripping cache counters -> no_cache_counter
        res_nocache = L.verify_prompt_cache(
            "openai",
            "https://example.com/v1",
            "gpt-6.2-sol",
            "sk-offline",
            requester=lambda turn_idx, p, h, b: {
                "ok": True,
                "status": 200,
                "ttft_s": 1.1,
                "total_s": 1.4,
                "usage": {"prompt_tokens": 2440, "prompt_tokens_details": {"cached_tokens": 0}},
            },
        )
        self.assertTrue(res_nocache["ok"])
        self.assertEqual(res_nocache["cache_verdict"], "no_cache_counter")
        self.assertEqual(res_nocache["cached_tokens"], 0)

    def test_verify_thinking_signature_offline_authentic_and_stripped_proxy(self):
        orig_sig = "EqQBCgIYAhIMAuthenticAnthropicCryptographicThinkingSignatureBlock0123456789abcdef"
        seen = []

        def authentic_requester(turn_idx, path, headers, body):
            seen.append((turn_idx, path, headers, body))
            if turn_idx == 1:
                return {
                    "status": 200,
                    "body": {
                        "content": [
                            {"type": "thinking", "thinking": "37*43=1591", "signature": orig_sig},
                            {"type": "text", "text": "1591"},
                        ]
                    },
                }
            # Turn 2 must have 1 byte flipped in signature
            asst_sig = body["messages"][1]["content"][0]["signature"]
            self.assertNotEqual(asst_sig, orig_sig)
            self.assertEqual(len(asst_sig), len(orig_sig))
            diffs = sum(1 for a, b in zip(asst_sig, orig_sig) if a != b)
            self.assertEqual(diffs, 1)
            return {"status": 400, "body": {"type": "error"}, "error": "Invalid signature in thinking block"}

        res_ok = L.verify_thinking_signature(
            "https://api.anthropic.com",
            "claude-opus-5-5",
            "sk-offline",
            requester=authentic_requester,
        )
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0][1], "/v1/messages")
        self.assertEqual(seen[0][3]["thinking"], {"type": "enabled", "budget_tokens": 1024})
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["signature_verdict"], "verified_cryptographic_signature")
        self.assertEqual(res_ok["signature_length"], len(orig_sig))
        self.assertEqual(res_ok["turn1_status"], 200)
        self.assertEqual(res_ok["turn2_status"], 400)

        # Proxy that strips thinking.signature on Turn 2 and returns HTTP 200
        def stripped_proxy_requester(turn_idx, path, headers, body):
            if turn_idx == 1:
                return {
                    "status": 200,
                    "body": {"content": [{"type": "thinking", "thinking": "...", "signature": orig_sig}]},
                }
            return {"status": 200, "body": {"content": [{"type": "text", "text": "1610"}]}}

        res_strip = L.verify_thinking_signature(
            "https://proxy.example.com",
            "claude-opus-5-5",
            "sk-offline",
            requester=stripped_proxy_requester,
        )
        self.assertFalse(res_strip["ok"])
        self.assertEqual(res_strip["signature_verdict"], "suspect_stripped_thinking_proxy")
        self.assertEqual(res_strip["turn2_status"], 200)

        # Proxy missing thinking.signature on Turn 1
        res_missing = L.verify_thinking_signature(
            "https://proxy.example.com",
            "claude-opus-5-5",
            "sk-offline",
            requester=lambda t, p, h, b: {"status": 200, "body": {"content": [{"type": "text", "text": "1591"}]}},
        )
        self.assertFalse(res_missing["ok"])
        self.assertEqual(res_missing["signature_verdict"], "missing_thinking_signature")

    def test_verify_strict_schema_offline_valid_fenced_and_violation(self):
        valid_payload = json.dumps({
            "service": "edge-gateway",
            "http_port": 8443,
            "coupon_code": None,
            "routing": {"tls_enabled": True, "fallback_region": None},
        })

        # 1) Valid /v1/responses strict schema enforcement
        res_resp = L.verify_strict_schema(
            "responses",
            "https://api.openai.com/v1",
            "gpt-6.2-sol",
            "sk-offline",
            requester=lambda p, h, b: {
                "status": 200,
                "total_s": 0.42,
                "body": {"output_text": valid_payload},
            },
        )
        self.assertTrue(res_resp["ok"])
        self.assertEqual(res_resp["path"], "/v1/responses")
        self.assertEqual(res_resp["schema_verdict"], "verified_strict_schema")
        self.assertIsNone(res_resp["parsed_output"]["coupon_code"])

        # 2) Markdown code-fence wrapper rejected
        res_fenced = L.verify_strict_schema(
            "openai",
            "https://api.openai.com/v1",
            "gpt-6.2-sol",
            "sk-offline",
            requester=lambda p, h, b: {
                "status": 200,
                "total_s": 0.50,
                "body": {"choices": [{"message": {"content": f"```json\n{valid_payload}\n```"}}]},
            },
        )
        self.assertFalse(res_fenced["ok"])
        self.assertEqual(res_fenced["schema_verdict"], "markdown_fenced_or_invalid_json")

        # 3) Schema violation: extra property or bool masquerading as int
        bad_payload = json.dumps({
            "service": "edge-gateway",
            "http_port": True,
            "coupon_code": "PROMO",
            "routing": {"tls_enabled": True, "fallback_region": "eu-west"},
        })
        res_bad = L.verify_strict_schema(
            "openai",
            "https://api.openai.com/v1",
            "gpt-6.2-sol",
            "sk-offline",
            requester=lambda p, h, b: {
                "status": 200,
                "total_s": 0.31,
                "body": {"choices": [{"message": {"content": bad_payload}}]},
            },
        )
        self.assertFalse(res_bad["ok"])
        self.assertEqual(res_bad["schema_verdict"], "schema_constraint_violation")

    def test_format_full_audit_scorecard_markdown(self):
        md = L.format_full_audit_scorecard(
            models=["claude-opus-5-5"],
            summaries=[{
                "model": "claude-opus-5-5",
                "success_rate": 100.0,
                "ttft_p50_s": 1.82,
                "ttft_p95_s": 4.91,
                "tokens_estimated": False,
                "stream_verdict": "genuine_sse",
            }],
            cache_verifications=[{
                "model": "claude-opus-5-5",
                "cache_verdict": "verified_stateful_cache",
                "cached_tokens": 2410,
            }],
            schema_verifications=[{
                "model": "claude-opus-5-5",
                "ok": True,
                "schema_verdict": "verified_strict_schema",
            }],
            signature_verifications=[{
                "model": "claude-opus-5-5",
                "ok": True,
                "signature_verdict": "verified_cryptographic_signature",
            }],
        )
        self.assertIn("### 5-Probe Gateway Authenticity Scorecard (`llm-latency v0.5.0`)", md)
        self.assertIn("`verified_cryptographic_signature`", md)
        self.assertIn("`verified_strict_schema`", md)
        self.assertIn("`verified_stateful_cache`", md)


class LatencyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
        cls.srv.seen = []
        cls.srv.cached_prefixes = set()
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.srv.server_port}"
        try:
            with socket.create_connection(("127.0.0.1", cls.srv.server_port), timeout=1.0) as probe:
                probe.sendall(b"GET /ping HTTP/1.0\r\n\r\n")
                probe.recv(64)
        except PermissionError as exc:
            cls.srv.shutdown()
            raise unittest.SkipTest(f"Loopback TCP sockets restricted in this sandbox: {exc}")

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def req(self, model, api="openai", base=None, **kw):
        return L.one_request(api, base or self.base + "/v1", model, "hi", 64, "sk-test", 10, kw.get("reasoning", False))

    def test_version_is_0_5_0_loopback(self):
        self.assertEqual(L.__version__, "0.5.0")

    def test_openai_stream_is_timed(self):
        r = self.req("m")
        self.assertTrue(r.ok, r.error)
        self.assertGreaterEqual(r.ttft, FIRST_DELAY)
        self.assertLess(r.ttft, FIRST_DELAY + 0.3)
        self.assertGreater(r.total, r.ttft + CHUNK_DELAY * (CHUNKS - 1) * 0.8)
        self.assertEqual(r.output_tokens, 40)
        self.assertFalse(r.tokens_estimated)
        self.assertGreater(r.tps, 0)
        self.assertEqual(r.chunk_count, CHUNKS)
        self.assertEqual(r.stream_verdict, "genuine_sse")

    def test_openai_request_shape(self):
        self.req("shape")
        path, headers, body = [s for s in self.srv.seen if s[2]["model"] == "shape"][-1]
        self.assertEqual(path, "/v1/chat/completions")
        self.assertEqual(headers["Authorization"], "Bearer sk-test")
        self.assertTrue(body["stream"])
        self.assertEqual(body["stream_options"], {"include_usage": True})

    def test_responses_build_request_and_parse_event(self):
        path, headers, raw_body = L.build_request(
            "responses", "https://byesu.com/v1", "gpt-6.2-sol", "Explain raft", 256, "sk-resp"
        )
        self.assertEqual(path, "/v1/responses")
        self.assertEqual(headers["Authorization"], "Bearer sk-resp")
        self.assertEqual(
            json.loads(raw_body.decode()),
            {"model": "gpt-6.2-sol", "input": "Explain raft", "max_output_tokens": 256, "stream": True},
        )

        # Delta text
        txt, tok, err, reas, rtok = L.parse_event(
            "responses", {"type": "response.output_text.delta", "delta": "hello"}, False
        )
        self.assertEqual((txt, tok, err, reas, rtok), ("hello", None, None, False, None))

        # Reasoning summary & text deltas
        for ev_type in ("response.reasoning_summary_text.delta", "response.reasoning_text.delta"):
            txt_hide, _, _, reas_hide, _ = L.parse_event("responses", {"type": ev_type, "delta": "plan"}, False)
            self.assertEqual(txt_hide, "")
            self.assertTrue(reas_hide)
            txt_show, _, _, reas_show, _ = L.parse_event("responses", {"type": ev_type, "delta": "plan"}, True)
            self.assertEqual(txt_show, "plan")
            self.assertTrue(reas_show)

        # Completed usage extraction
        _, out_tok, err_c, _, r_tok = L.parse_event(
            "responses",
            {
                "type": "response.completed",
                "response": {"usage": {"output_tokens": 320, "output_tokens_details": {"reasoning_tokens": 200}}},
            },
            False,
        )
        self.assertIsNone(err_c)
        self.assertEqual(out_tok, 320)
        self.assertEqual(r_tok, 200)

        # Errors
        _, _, err1, _, _ = L.parse_event("responses", {"type": "error", "error": {"message": "bad param"}}, False)
        self.assertIn("bad param", err1)
        _, _, err2, _, _ = L.parse_event(
            "responses", {"type": "response.failed", "response": {"error": {"message": "server abort"}}}, False
        )
        self.assertIn("server abort", err2)

    def test_responses_end_to_end_stream_and_reasoning(self):
        r = self.req("gpt-6.2-sol", api="responses")
        self.assertTrue(r.ok, r.error)
        self.assertEqual(r.output_tokens, 40)
        self.assertEqual(r.chunk_count, CHUNKS)
        self.assertEqual(r.stream_verdict, "genuine_sse")
        path, headers, body = [s for s in self.srv.seen if s[2]["model"] == "gpt-6.2-sol"][-1]
        self.assertEqual(path, "/v1/responses")
        self.assertEqual(headers["Authorization"], "Bearer sk-test")
        self.assertEqual(body["max_output_tokens"], 64)

        rr = self.req("resp-reasoner", api="responses")
        self.assertTrue(rr.ok, rr.error)
        self.assertEqual(rr.output_tokens, 540)
        self.assertEqual(rr.tps_basis, "visible")
        self.assertGreaterEqual(rr.ttft, FIRST_DELAY + 0.2)

        rr_counted = self.req("resp-reasoner", api="responses", reasoning=True)
        self.assertTrue(rr_counted.ok, rr_counted.error)
        self.assertLess(rr_counted.ttft, rr.ttft - 0.1)

        failed = self.req("resp-failed", api="responses")
        self.assertFalse(failed.ok)
        self.assertIn("responses quota hit", failed.error)

    def test_fake_stream_cadence_classification_unit_and_mock(self):
        # Single chunk
        self.assertEqual(L.classify_stream_cadence([0.25], 0.25), (1, None, None, None, "single_chunk"))
        # Two chunks
        self.assertEqual(L.classify_stream_cadence([0.25, 0.29], 0.25), (2, None, None, None, "genuine_sse"))
        # Progressive 8 chunks at 25ms cadence
        prog_ts = [0.30 + i * 0.025 for i in range(8)]
        cnt, p50_g, max_g, br, verd = L.classify_stream_cadence(prog_ts, 0.30)
        self.assertEqual(cnt, 8)
        self.assertAlmostEqual(p50_g, 25.0, places=1)
        self.assertAlmostEqual(max_g, 25.0, places=1)
        self.assertEqual(br, 0.0)
        self.assertEqual(verd, "genuine_sse")

        # Suspect buffered dump: 1.1s wait then 8 chunks within 7ms
        buf_ts = [1.100 + i * 0.001 for i in range(8)]
        cnt_b, p50_b, _, br_b, verd_b = L.classify_stream_cadence(buf_ts, 1.100)
        self.assertEqual(cnt_b, 8)
        self.assertLess(p50_b, 5.0)
        self.assertEqual(br_b, 1.0)
        self.assertEqual(verd_b, "suspect_buffered")

        # Fast local inference with low TTFT (0.05s < 0.8s) is NOT flagged as buffered proxy
        fast_ts = [0.050 + i * 0.001 for i in range(8)]
        self.assertEqual(L.classify_stream_cadence(fast_ts, 0.050)[4], "genuine_sse")

        # End-to-end mock server buffered proxy test
        r_buf = self.req("buffered-proxy")
        self.assertTrue(r_buf.ok, r_buf.error)
        self.assertEqual(r_buf.chunk_count, CHUNKS)
        self.assertGreaterEqual(r_buf.ttft, 0.8)
        self.assertGreaterEqual(r_buf.burst_ratio, 0.8)
        self.assertEqual(r_buf.stream_verdict, "suspect_buffered")

        buf_out = io.StringIO()
        L.print_table([L.summarize([r_buf])], out=buf_out, detect_fake_stream=True)
        rendered = buf_out.getvalue()
        self.assertIn("suspect_buffered", rendered)
        self.assertIn("burst<5ms", rendered)

    def test_compare_with_baseline_and_cli_flags(self):
        summary = {
            "model": "gpt-6.2-sol",
            "ttft_p50_s": 4.00,
            "ttft_p95_s": 20.00,
            "tps_p50": 52.6,
        }
        cmp_res = L.compare_with_baseline(summary, MOCK_BASELINE)
        self.assertTrue(cmp_res["matched"])
        self.assertEqual(cmp_res["baseline_model"], "gpt-6.2-sol")
        self.assertAlmostEqual(cmp_res["delta"]["ttft_p50_s"], -2.32, places=2)
        self.assertAlmostEqual(cmp_res["delta"]["ttft_p95_s"], -14.56, places=2)
        self.assertAlmostEqual(cmp_res["delta"]["tps_p50"], 6.0, places=1)
        self.assertIn("gpt-6.2-sol:", cmp_res["line"])

        # Canonical normalization match (e.g. claude-opus-5.5-20261101 -> claude-opus-5-5)
        cmp_norm = L.compare_with_baseline(
            {"model": "anthropic/claude-opus-5.5-20261101", "ttft_p50_s": 1.80, "ttft_p95_s": 5.00, "tps_p50": 141.0},
            MOCK_BASELINE,
        )
        self.assertTrue(cmp_norm["matched"])
        self.assertEqual(cmp_norm["baseline_model"], "claude-opus-5-5")

        # Unknown model
        cmp_miss = L.compare_with_baseline({"model": "custom-local-7b", "ttft_p50_s": 0.2}, MOCK_BASELINE)
        self.assertFalse(cmp_miss["matched"])

        # End-to-end CLI run with --api responses, --detect-fake-stream, --compare-baseline URL, and --json
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            json_path = tf.name
        try:
            out_buf = io.StringIO()
            with redirect_stdout(out_buf):
                rc = L.main([
                    "--api", "responses",
                    "--base-url", self.base + "/v1",
                    "--model", "gpt-6.2-sol",
                    "--api-key", "sk-test",
                    "-n", "2",
                    "--warmup", "0",
                    "--detect-fake-stream",
                    "--compare-baseline", f"{self.base}/benchmarks/latest.json",
                    "--json", json_path,
                ])
            self.assertEqual(rc, 0)
            cli_out = out_buf.getvalue()
            self.assertIn("genuine_sse", cli_out)
            self.assertIn("Baseline delta vs", cli_out)
            with open(json_path, encoding="utf-8") as fh:
                saved = json.load(fh)
            self.assertEqual(saved["api"], "responses")
            self.assertEqual(len(saved["baseline_comparisons"]), 1)
            self.assertTrue(saved["baseline_comparisons"][0]["matched"])
        finally:
            if os.path.exists(json_path):
                os.remove(json_path)

    def test_tokens_are_estimated_without_usage(self):
        r = self.req("no-usage")
        self.assertTrue(r.ok, r.error)
        self.assertTrue(r.tokens_estimated)
        self.assertEqual(r.output_tokens, round(len("word ") * CHUNKS / 4))

    def test_anthropic_stream_and_request_shape(self):
        for base in (self.base, self.base + "/v1"):
            r = self.req("claude", api="anthropic", base=base)
            self.assertTrue(r.ok, r.error)
            self.assertEqual(r.output_tokens, 40)
        path, headers, body = [s for s in self.srv.seen if s[2]["model"] == "claude"][-1]
        self.assertEqual(path, "/v1/messages")
        self.assertEqual(headers["x-api-key"], "sk-test")
        self.assertIn("anthropic-version", headers)
        self.assertEqual(body["max_tokens"], 64)

    def test_reasoning_is_excluded_from_ttft_by_default(self):
        visible = self.req("thinker", api="anthropic", base=self.base)
        counted = self.req("thinker", api="anthropic", base=self.base, reasoning=True)
        self.assertGreaterEqual(visible.ttft, FIRST_DELAY + 0.2)
        self.assertLess(counted.ttft, visible.ttft - 0.1)

    def test_hidden_reasoning_tokens_do_not_inflate_speed(self):
        plain = self.req("m")
        reasoner = self.req("reasoner")
        self.assertEqual(reasoner.output_tokens, 1040)
        self.assertLess(reasoner.tps, plain.tps * 1.5)

    def test_streamed_thinking_starts_the_speed_clock(self):
        r = self.req("thinker", api="anthropic", base=self.base)
        visible_only = r.output_tokens / (r.total - r.ttft)
        self.assertLess(r.tps, visible_only * 0.7)

    def test_omitted_thinking_still_starts_the_speed_clock(self):
        r = self.req("silent-thinker", api="anthropic", base=self.base)
        self.assertGreaterEqual(r.ttft, FIRST_DELAY + 0.2)
        self.assertLess(r.tps, r.output_tokens / (r.total - r.ttft) * 0.7)

    def test_tps_basis_is_recorded(self):
        self.assertEqual(self.req("m").tps_basis, "no_reasoning_info")
        self.assertEqual(self.req("reasoner").tps_basis, "visible")
        self.assertEqual(self.req("no-usage").tps_basis, "estimated")
        for model in ("claude", "thinker", "silent-thinker"):
            self.assertEqual(self.req(model, api="anthropic", base=self.base).tps_basis, "all_output")

    def test_mixed_tps_basis_is_visible_in_summary(self):
        s = L.summarize([self.req("m"), self.req("reasoner")])
        self.assertEqual(s["tps_basis"], "no_reasoning_info+visible")

    def test_http_error_is_a_failure(self):
        r = self.req("broken")
        self.assertFalse(r.ok)
        self.assertEqual(r.status, 500)
        self.assertIn("upstream exploded", r.error)

    def test_midstream_error_is_a_failure(self):
        r = self.req("midstream-error")
        self.assertFalse(r.ok)
        self.assertIn("overloaded", r.error)

    def test_truncated_stream_is_a_failure(self):
        r = self.req("cut-off")
        self.assertFalse(r.ok)
        self.assertIn("terminator", r.error)

    def test_connection_refused_is_a_failure(self):
        r = L.one_request("openai", "http://127.0.0.1:9/v1", "m", "hi", 8, "k", 2, False)
        self.assertFalse(r.ok)
        self.assertTrue(r.error)

    def test_summary_and_exit_code(self):
        results = L.run("openai", self.base + "/v1", "m", "hi", 64, "k", 6, 3, 10, False)
        s = L.summarize(results)
        self.assertEqual(s["requests"], 6)
        self.assertEqual(s["success_rate"], 100.0)
        self.assertLessEqual(s["ttft_p50_s"], s["ttft_p95_s"])
        self.assertEqual(L.main(["--base-url", self.base + "/v1", "--model", "m", "--api-key", "k", "-n", "2", "--warmup", "0"]), 0)
        self.assertEqual(L.main(["--base-url", self.base + "/v1", "--model", "broken", "--api-key", "k", "-n", "2", "--warmup", "0"]), 1)

    def test_quantile(self):
        self.assertEqual(L.quantile([1, 2, 3, 4, 5], 0.5), 3)
        self.assertAlmostEqual(L.quantile([1, 2, 3, 4], 0.95), 3.85)
        self.assertIsNone(L.quantile([], 0.5))

    def test_verify_cache_and_markdown_cli_end_to_end(self):
        # Anthropic stateful cache verification over loopback SSE
        anth = L.verify_prompt_cache("anthropic", self.base, "claude-opus-5-5", "sk-test", timeout=10.0)
        self.assertTrue(anth["ok"], anth["error"])
        self.assertEqual(anth["cache_verdict"], "verified_stateful_cache")
        self.assertEqual(anth["cached_tokens"], 2410)
        self.assertGreater(anth["ttft_speedup_x"], 1.5)

        # Stateless proxy without cache counters
        miss = L.verify_prompt_cache("anthropic", self.base, "nocache-proxy", "sk-test", timeout=10.0)
        self.assertTrue(miss["ok"], miss["error"])
        self.assertEqual(miss["cache_verdict"], "no_cache_counter")
        self.assertEqual(miss["cached_tokens"], 0)

        # CLI run combining --api responses, --verify-cache, --detect-fake-stream, --markdown, and --json
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            json_path = tf.name
        try:
            md_out = io.StringIO()
            with redirect_stdout(md_out):
                rc = L.main(
                    [
                        "--api",
                        "responses",
                        "--base-url",
                        self.base + "/v1",
                        "--model",
                        "gpt-6.2-sol",
                        "--api-key",
                        "sk-test",
                        "-n",
                        "2",
                        "--warmup",
                        "0",
                        "--detect-fake-stream",
                        "--verify-cache",
                        "--markdown",
                        "--json",
                        json_path,
                    ]
                )
            self.assertEqual(rc, 0)
            rendered = md_out.getvalue()
            self.assertIn("| Model | Success | TTFT p50 | TTFT p95 | tok/s p50 | Gap p50 | Burst<5ms | Stream Verdict |", rendered)
            self.assertIn("https://github.com/amdmsz/llm-latency", rendered)
            self.assertIn("https://byesu.com/benchmarks", rendered)
            self.assertIn("`verified_stateful_cache`", rendered)
            with open(json_path, encoding="utf-8") as fh:
                saved = json.load(fh)
            self.assertEqual(saved["cache_verifications"][0]["cache_verdict"], "verified_stateful_cache")
            self.assertEqual(saved["cache_verifications"][0]["cached_tokens"], 2410)
        finally:
            if os.path.exists(json_path):
                os.remove(json_path)

    def test_full_audit_5_probe_anthropic_and_tamper_detection_end_to_end(self):
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            json_path = tf.name
        try:
            audit_out = io.StringIO()
            with redirect_stdout(audit_out):
                rc = L.main(
                    [
                        "--api",
                        "anthropic",
                        "--base-url",
                        self.base,
                        "--model",
                        "claude-opus-5-5",
                        "--api-key",
                        "sk-test",
                        "-n",
                        "2",
                        "--warmup",
                        "0",
                        "--full-audit",
                        "--markdown",
                        "--json",
                        json_path,
                    ]
                )
            self.assertEqual(rc, 0)
            rendered = audit_out.getvalue()
            self.assertIn("### 5-Probe Gateway Authenticity Scorecard (`llm-latency v0.5.0`)", rendered)
            self.assertIn("`verified_cryptographic_signature`", rendered)
            self.assertIn("`verified_strict_schema`", rendered)
            self.assertIn("`verified_stateful_cache`", rendered)
            self.assertIn("`genuine_sse`", rendered)
            with open(json_path, encoding="utf-8") as fh:
                saved = json.load(fh)
            self.assertTrue(saved["signature_verifications"][0]["ok"])
            self.assertEqual(saved["signature_verifications"][0]["turn2_status"], 400)
            self.assertTrue(saved["schema_verifications"][0]["ok"])

            # Failing proxies return non-zero exit code on -n 0 probe-only checks
            err_out = io.StringIO()
            with redirect_stdout(err_out):
                rc_strip = L.main(
                    [
                        "--api",
                        "anthropic",
                        "--base-url",
                        self.base,
                        "--model",
                        "stripped-sig-proxy",
                        "--api-key",
                        "sk-test",
                        "-n",
                        "0",
                        "--verify-signature",
                    ]
                )
            self.assertEqual(rc_strip, 1)
            self.assertIn("suspect_stripped_thinking_proxy", err_out.getvalue())

            err_schema = io.StringIO()
            with redirect_stdout(err_schema):
                rc_fenced = L.main(
                    [
                        "--api",
                        "responses",
                        "--base-url",
                        self.base + "/v1",
                        "--model",
                        "fenced-schema-proxy",
                        "--api-key",
                        "sk-test",
                        "-n",
                        "0",
                        "--verify-schema",
                    ]
                )
            self.assertEqual(rc_fenced, 1)
            self.assertIn("markdown_fenced_or_invalid_json", err_schema.getvalue())
        finally:
            if os.path.exists(json_path):
                os.remove(json_path)


if __name__ == "__main__":
    unittest.main()

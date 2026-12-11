# llm-latency: LLM API Streaming TTFT p50/p95 Benchmark, Fake-Streaming Proxy Detector & 5-Probe Gateway Verifier

**English** · [Русский](./README.ru.md) · [فارسی](./README.fa.md) · [Engineering Hub (`amdmsz.github.io`)](https://amdmsz.github.io/)

> **Key Takeaways (Verified December 2026)**
> - **Zero external dependencies (`v0.5.0`)**: Single-file Python 3.9+ standard-library CLI (`http.client`, `ssl`, `time.perf_counter`, `json`) benchmarking **3** native wire protocols — Anthropic Messages (`/v1/messages`), OpenAI Responses (`/v1/responses`), and OpenAI Chat Completions (`/v1/chat/completions`).
> - **5 deterministic gateway probes (`--full-audit`)**: Audits **(1)** streaming `TTFT p50/p95` & `usage` token accounting, **(2)** sub-`5 ms` SSE inter-chunk burst cadence (`--detect-fake-stream`), **(3)** 2-turn `~2,400`-token stateful `0.1x` prompt cache hits (`--verify-cache`), **(4)** nested `strict: true` JSON Schema enforcement (`--verify-schema`), and **(5)** 2-turn cryptographic `thinking.signature` 1-byte tamper rejection (`--verify-signature`).
> - **Fake-streaming proxy detection threshold**: Flags buffered synchronous wrappers (`suspect_buffered`) when `k >= 6` chunks follow `TTFT >= 0.80 s`, dump inside an `< 80 ms` delivery window, and exhibit **`>= 0.80` sub-`5.0 ms` burst ratio** (versus `14–60 ms` natural autoregressive GPU frame spacing).
> - **Cryptographic `thinking.signature` tamper gate**: Requests `budget_tokens: 1024` on `/v1/messages`, verifies Turn 1 `signature` length **`>= 64` bytes**, flips **1 byte** on Turn 2, and asserts upstream returns **HTTP `400`** rejection rather than HTTP `200` from a thinking-stripping translation proxy.
> - **Production tail-latency baseline (`55` active models, `>= 500` calls/model, week `2026-11-30 → 2026-12-06`)**: Live CC BY 4.0 telemetry shows `claude-opus-5-5` at **`1.86 s` TTFT p50 / `5.17 s` p95** (`2.8x` tail, `133.5 tok/s`), `gpt-6.2-sol` at **`4.30 s` p50 / `19.59 s` p95** (`4.6x` tail), `gemini-4-neon` at **`6.55 s` p50 / `25.88 s` p95**, and `gemini-4-carbon` at **`14.21 s` p50 / `70.37 s` p95**.

Run zero-clone via `uvx` or execute `llm_latency.py` directly with `python3` from the exact container, VPC, or CI runner where your production code runs:

```bash
export LLM_API_KEY=sk-...

# Complete 5-Probe Gateway Audit + GFM Markdown Scorecard on Anthropic /v1/messages
uvx --from git+https://github.com/amdmsz/llm-latency@v0.5.0 llm-latency \
  --api anthropic --base-url https://api.anthropic.com \
  --model claude-opus-5-5 -n 20 --full-audit --compare-baseline --markdown

# Benchmark OpenAI /v1/responses with fake-stream, cache & strict schema checks
python3 llm_latency.py --api responses --base-url https://api.openai.com/v1 \
  --model gpt-6.2-sol -n 20 --full-audit --compare-baseline --markdown
```

Sample `--full-audit --markdown` 5-Probe Gateway Authenticity Scorecard:

```markdown
### 5-Probe Gateway Authenticity Scorecard (`llm-latency v0.5.0`)

| Model | 1. TTFT & Usage | 2. Fake-Stream SSE | 3. Stateful Cache (`0.1x`) | 4. Strict JSON Schema | 5. `thinking.signature` |
| --- | --- | --- | --- | --- | --- |
| `claude-opus-5-5` | PASS (`p50=1.86s`, `p95=5.17s`, `exact`) | PASS (`genuine_sse`) | PASS (`verified_stateful_cache`, `2418 tok`) | PASS (`verified_strict_schema`) | PASS (`verified_cryptographic_signature`) |
```

---

## Detect Fake-Streaming Buffered SSE Proxies (--detect-fake-stream)

Intermediary relays and unconfigured L7 reverse proxies (`proxy_buffering on;` without `X-Accel-Buffering: no`) frequently accept `"stream": true` and return `Content-Type: text/event-stream`, yet hold the entire completion in memory for `8–30 seconds` before flushing synthetic `data:` lines in a single socket burst. For IDE agents and web clients, this causes multi-second terminal freezes, prematurely trips `30 s` idle-socket read timeouts, and inflates naive `tok/s` calculations.

`llm-latency --detect-fake-stream` records monotonic `time.perf_counter()` arrival timestamps `t_0 .. t_{k-1}` across every content-bearing SSE chunk (`k >= 4`) and computes inter-chunk gaps `Δt_i = (t_i - t_{i-1}) * 1000` ms plus the sub-`5.0 ms` burst ratio:

| Stream Verdict | Wire Criterion | Root Cause |
| --- | --- | --- |
| `genuine_sse` | `k >= 2`, progressive inter-chunk cadence (`14–60 ms` typical GPU decode spacing, burst ratio `< 0.80`) | Direct pass-through SSE token streaming |
| `suspect_buffered` | `k >= 6`, `ttft >= 0.80 s`, total delivery window `(t_{k-1} - t_0) < 80 ms`, and **`burst_ratio >= 0.80`** | Non-streaming wrapper buffering full upstream response and replaying synthetic SSE lines |
| `single_chunk` | `k == 1` (entire text arrived in one SSE event) | Coarse chunk aggregation or ultra-short completion |

```bash
python3 llm_latency.py --api responses --base-url https://byesu.com/v1 \
  --model gpt-6.2-sol -n 20 --detect-fake-stream --markdown
```

---

## Verify Anthropic thinking.signature & Catch Silent Model Downgrades (--verify-signature)

Asking a model *"What model are you?"* in chat provides zero cryptographic proof of upstream authenticity: a proxy can inject a hidden system prompt, and genuine frontier weights routinely misstate commercial release tags finalized after training.

On native Anthropic `/v1/messages`, extended-thinking models (`claude-opus-5-5`, `claude-sonnet-5-5`, `claude-fable-5-2`) emit a `thinking` block signed by Anthropic's cluster key (`thinking.signature`). Translation wrappers that convert `/v1/messages` into `/v1/chat/completions` silently strip `thinking.signature`, breaking multi-turn `tool_use -> tool_result` reasoning continuity.

Passing `--verify-signature` runs a deterministic **2-turn cryptographic tamper test** (`-n 0` skips latency loops if you only want the probe):

1. **Turn 1**: Sends `thinking: {"type": "enabled", "budget_tokens": 1024}` on `/v1/messages` and verifies the response includes a `thinking` block with `len(signature) >= 64`.
2. **Turn 2 (1-Byte Signature Mutation)**: Flips exactly **1 character** inside `thinking.signature` and replays `[user_1, assistant_tampered, user_2]` back to `/v1/messages`:
   - `verified_cryptographic_signature` (**PASS**): Upstream cryptographically validates the block and rejects the 1-byte tamper with **HTTP `400`**.
   - `suspect_stripped_thinking_proxy` (**FAIL**, exit code `1`): Proxy strips or ignores `thinking.signature` and returns **HTTP `200`**.

```bash
python3 llm_latency.py --api anthropic --base-url https://byesu.com \
  --model claude-opus-5-5 -n 0 --verify-signature --markdown
```

---

## Verify Stateful 0.1x Prompt Caching (--verify-cache)

Multi-turn coding agents (Claude Code, Codex CLI, Cursor, Cline, OpenHands) resend a `25,000–80,000`-token static prefix (system prompt + MCP tool schemas + repository map) on every turn. Stateless proxy round-robining, stripped `cache_control` blocks, or injected per-request system headers prevent cache hits and inflate input token spend by `4x–9x` without raising HTTP errors.

Passing `--verify-cache` executes a 2-turn probe using a deterministic `~2,400`-token RFC-style specification prefix scoped to a fresh UUID nonce (safely above the `2,048`-token cache activation threshold without cross-run pollution):

- **Turn 1 (Cache Write)**: Attaches `cache_control: {"type": "ephemeral"}` on `--api anthropic` (or tests automatic prefix caching on `--api responses` / `--api openai`).
- **Turn 2 (Cache Read)**: Repeats the byte-identical prefix and verifies `cache_read_input_tokens > 0` or `cached_tokens > 0`, reporting `verified_stateful_cache`, `cached_tokens`, `turn1_ttft_s`, `turn2_ttft_s`, and `ttft_speedup_x`.
- **Engineering Break-Even Caveat**: Because explicit Anthropic cache writes carry a `1.25x` (5-minute TTL) or `2.0x` (1-hour TTL) write multiplier against `0.1x` cached reads, workloads that send only `N = 1` isolated call per TTL window (or mutate timestamps inside the system prefix) pay a `1.25x` to `2.0x` write premium instead of saving tokens. Use explicit `cache_control` only when `>= 2` requests share a byte-identical prefix within the TTL window.

```bash
python3 llm_latency.py --api anthropic --base-url https://byesu.com \
  --model claude-sonnet-5-5 -n 0 --verify-cache --markdown
```

---

## Validate Strict JSON Schema Enforcement (--verify-schema)

On `/v1/responses` (`text.format`) and `/v1/chat/completions` (`response_format`), `"strict": true` compiles your JSON Schema into a logit-level constrained decoding grammar rather than a best-effort prompt hint. Low-fidelity wrappers often downgrade `response_format` into a hidden prompt instruction, leaking ```` ```json ```` Markdown fences, omitting nullable keys, or violating `additionalProperties: false`.

`--verify-schema` dispatches a nested `strict: true` schema (`additionalProperties: false` at every object depth, complete `required` arrays, strict integer/boolean typing, and `["string", "null"]` nullable unions) and validates the raw response with zero fence stripping:

- `verified_strict_schema` (**PASS**): Raw output parses cleanly via `json.loads()` and satisfies every nested required key, type constraint, and `null` union.
- `markdown_fenced_or_invalid_json` / `schema_constraint_violation` (**FAIL**, exit code `1`): Proxy leaked Markdown fences or failed constrained grammar enforcement.

```bash
python3 llm_latency.py --api responses --base-url https://byesu.com/v1 \
  --model gpt-6.1-sol -n 0 --verify-schema --markdown
```

---

## December 2026 Production TTFT p50 vs p95 Baseline Across 20 Flagship Models (CC BY 4.0)

Single-request benchmarks hide heavy tail latency. In a `12`-step agent loop with a `30 s` HTTP read timeout, even a `5%` per-step timeout breach (`TTFT p95 > 30 s`) compounds to `1 - 0.95^12 ≈ 46.0%` end-to-end workflow failure.

The table below is pulled directly from the live **CC BY 4.0** production telemetry feed ([`https://byesu.com/benchmarks/latest.json`](https://byesu.com/benchmarks/latest.json), measurement window `2026-11-30 → 2026-12-06`, updated `2026-12-07 02:20 UTC`, `>= 500` real production requests per model across `55` tracked models; pass `--compare-baseline` to diff your local run against this feed):

| Model | Provider | Success Rate (%) | TTFT `p50` | TTFT `p95` | Tail Ratio (`p95/p50`) | Output `tok/s` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `claude-opus-5-5` | Anthropic | 99.90 | 1.86s | 5.17s | **2.8x** | 133.5 |
| `claude-sonnet-5-5` | Anthropic | 99.90 | 1.82s | 5.55s | **3.0x** | 124.1 |
| `claude-fable-5-2` | Anthropic | 99.63 | 1.88s | 5.07s | **2.7x** | 131.3 |
| `claude-haiku-5-5` | Anthropic | 98.08 | 1.94s | 5.85s | **3.0x** | 123.4 |
| `claude-opus-5` | Anthropic | 99.97 | 1.75s | 5.31s | **3.0x** | 119.0 |
| `claude-sonnet-5` | Anthropic | 99.99 | 1.53s | 4.83s | **3.2x** | 103.5 |
| `claude-haiku-4-5` | Anthropic | 99.25 | 1.37s | 2.86s | **2.1x** | 105.2 |
| `gpt-6.2-sol` | OpenAI | 99.39 | 4.30s | 19.59s | **4.6x** | 25.4 |
| `gpt-6.2-astra` | OpenAI | 99.51 | 3.75s | 17.09s | **4.6x** | 52.3 |
| `gpt-6.1-sol` | OpenAI | 99.63 | 3.30s | 15.36s | **4.7x** | 45.5 |
| `gpt-6-sol` | OpenAI | 99.35 | 3.32s | 11.36s | **3.4x** | 58.3 |
| `gpt-6-astra` | OpenAI | 99.66 | 3.80s | 16.76s | **4.4x** | 42.9 |
| `gpt-6-luna` | OpenAI | 99.67 | 5.90s | 36.24s | **6.1x** | 49.9 |
| `gemini-4-neon` | Google | 96.02 | 6.55s | 25.88s | **4.0x** | 114.5 |
| `gemini-4-hydrogen` | Google | 87.69 | 3.73s | 15.73s | **4.2x** | 93.0 |
| `gemini-4-carbon` | Google | 89.59 | 14.21s | 70.37s | **5.0x** | 72.5 |
| `gemini-4-argon` | Google | 54.50 | 11.64s | 68.81s | **5.9x** | 78.8 |
| `grok-4.7` | xAI | 98.87 | 2.78s | 12.37s | **4.4x** | 64.7 |
| `deepseek-v4.1-flash` | DeepSeek | 99.44 | 2.50s | 8.86s | **3.5x** | 204.8 |
| `kimi-k3` | Moonshot AI | 99.45 | 2.51s | 8.99s | **3.6x** | 133.7 |

*(Note: Google automatically reroutes `gemini-4-argon` API traffic to `gemini-4-carbon` starting **December 15, 2026**; latency-sensitive workloads should pin `gemini-4-neon` explicitly.)*

---

## CLI Reference & Output Metrics

| Flag | Default | Description |
| --- | --- | --- |
| `--base-url` | required | Include `/v1` for OpenAI Chat & Responses (`https://api.openai.com/v1`); root origin for Anthropic (`https://api.anthropic.com` or `https://byesu.com`) |
| `--model` | required | Target model ID; pass multiple `--model` flags to benchmark side-by-side |
| `--api` | `openai` | `openai` (`/chat/completions`), `responses` (`/responses`), or `anthropic` (`/v1/messages`) |
| `--api-key` | `$LLM_API_KEY` | Never logged or persisted in `--json` / `--csv` reports |
| `-n`, `--requests` | `20` | Measured streaming requests per model (`0` allowed when running verification probes only) |
| `-c`, `--concurrency` | `1` | Parallel worker threads |
| `--warmup` | `1` | Unmeasured warmup requests before timing begins |
| `--max-tokens` | `512` | Output token cap (`max_completion_tokens`, `max_output_tokens`, or `max_tokens`) |
| `--timeout` | `120` | Per-request socket read timeout in seconds |
| `--count-reasoning` | off | Stop the TTFT clock on the first streamed reasoning/thinking delta |
| `--detect-fake-stream` | off | Measure SSE inter-chunk gap `p50`, `<5ms` burst ratio, and `genuine_sse` vs `suspect_buffered` verdict |
| `--verify-cache` | off | Run 2-turn `~2,400`-token nonced prefix probe for `cache_read_input_tokens` / `cached_tokens` & TTFT speedup |
| `--verify-signature` | off | Run 2-turn Anthropic `/v1/messages` extended-thinking `signature` 1-byte tamper rejection probe |
| `--verify-schema` | off | Validate nested `strict: true` JSON Schema (`additionalProperties: false` + nullable union) enforcement |
| `--full-audit` | off | Run streaming TTFT + `--detect-fake-stream` + `--verify-cache` + `--verify-schema` (+ `--verify-signature` on `anthropic`) and print the 5-Probe Scorecard |
| `--markdown` | off | Render copy-pasteable GitHub-Flavored Markdown tables ready for `$GITHUB_STEP_SUMMARY` |
| `--compare-baseline [URL]` | off | Diff `ttft p50`, `ttft p95`, and `tok/s` against `https://byesu.com/benchmarks/latest.json` (or local/custom JSON) |
| `--json`, `--csv` | off | Export full summaries, probe verdicts, baseline deltas, and per-request rows |

### Running the Offline & Loopback Unit Test Suite

```bash
python3 -m unittest discover -s tests -v
```

All 29 unit tests execute against mocked requesters and an in-process loopback HTTP/SSE server — zero external network calls or API keys required.

---

## Open-Source Ecosystem & CC BY 4.0 Datasets

*(Author disclosure: I work on [byesu](https://byesu.com), a dual-protocol OpenAI `/v1/responses` + Anthropic `/v1/messages` LLM API gateway; `llm-latency` is MIT-licensed and vendor-neutral across any compatible endpoint.)*

| Resource / Tool | Scope & License | Direct URL |
| --- | --- | --- |
| **Static Engineering & Telemetry Hub (`amdmsz.github.io`)** | 9 zero-framework static HTML5 engineering specs, calculators & datasets | [amdmsz.github.io](https://amdmsz.github.io/) |
| **5-Probe Gateway Verification Protocol Spec** | Wire-level invariants for `thinking.signature`, fake-stream SSE, `0.1x` cache & `count_tokens` | [amdmsz.github.io/llm-gateway-verification/](https://amdmsz.github.io/llm-gateway-verification/) |
| **55-Model Real-Traffic Latency Snapshot** | Static HTML5 `TTFT p50/p95`, tail ratio & `tok/s` reference table (`CC BY 4.0`) | [amdmsz.github.io/benchmarks-46-models/](https://amdmsz.github.io/benchmarks-46-models/) |
| **Strict JSON Schema Converter & `400` Fixer** | Interactive offline AST patcher for `additionalProperties: false` & nullable unions | [amdmsz.github.io/strict-json-schema-converter/](https://amdmsz.github.io/strict-json-schema-converter/) |
| **Dec 2026–2027 Deprecation & Reroute Hub** | Dec 11 `gpt-5`/`o3` `404` & Dec 15 `gemini-4-argon -> carbon` migration guides | [amdmsz.github.io/llm-deprecations-2026/](https://amdmsz.github.io/llm-deprecations-2026/) · [Gemini 4 Reroute](https://amdmsz.github.io/gemini-4-argon-carbon-december-15-reroute/) |
| **Claude Code Dual-Protocol & OpenRouter Matrix** | `ANTHROPIC_BASE_URL`, Batch `0.5x` vs Cache `0.1x` ROI & 7-gateway architecture matrix | [Claude Code Dual-Protocol](https://amdmsz.github.io/claude-code-dual-protocol/) · [OpenRouter Alternatives](https://amdmsz.github.io/openrouter-alternatives-prompt-caching/) |
| **`amdmsz/byesu-mcp` (`v0.6.1`, Official MCP Registry)** | 15 read-only MCP tools, GitHub Action (`uses: amdmsz/byesu-mcp@v0.6.1`) & Agent Skill (`MIT`) | [github.com/amdmsz/byesu-mcp](https://github.com/amdmsz/byesu-mcp) |
| **`amdmsz/ai-api-china-guide`** | Dual-protocol gateway architecture, `0.1x` caching & USDT/Alipay no-foreign-card guide (`CC0-1.0`) | [github.com/amdmsz/ai-api-china-guide](https://github.com/amdmsz/ai-api-china-guide) |
| **Live Weekly Telemetry Feed (JSON & CSV)** | Machine-readable weekly `TTFT p50/p95`, uptime & `tok/s` dataset (`CC BY 4.0`) | [byesu.com/benchmarks](https://byesu.com/benchmarks) · [`latest.json`](https://byesu.com/benchmarks/latest.json) |
| **Browser 5-Probe API Gateway Verifier** | Client-side zero-key Python 3 / `curl` probe generator | [docs.byesu.com/en/tools/api-verifier](https://docs.byesu.com/en/tools/api-verifier) |

MIT License.

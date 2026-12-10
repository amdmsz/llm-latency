# llm-latency

Measure time to first token, total latency, output speed and success rate of any OpenAI-compatible or Anthropic-native streaming endpoint, from where your code actually runs.

One file, standard library only, Python 3.9+. Run directly or zero-clone via `uvx`:

```bash
export LLM_API_KEY=sk-...
uvx --from git+https://github.com/amdmsz/llm-latency llm-latency \
  --base-url https://api.openai.com/v1 --model gpt-6.2-sol -n 20
```

Or run the single file directly with `python3`:

```bash
python3 llm_latency.py --base-url https://api.openai.com/v1 --model gpt-6.2-sol -n 20
```

```
model        n  success  ttft p50  ttft p95  total p50  total p95  tok/s p50
-----------  -  -------  --------  --------  ---------  ---------  ---------
gpt-6.2-sol  20   99.5%   0.612 s   1.904 s    4.310 s    6.722 s       58.3
```

(The numbers above are illustrative, not a measurement.)

## Why

Vendor status pages tell you whether an API is up. They do not tell you how long your users wait for the first token from your region, through your proxy, with your prompt. This script answers that with a few dozen real requests, and gives you percentiles instead of one average.

## Usage

Compare several models on the same endpoint:

```bash
python3 llm_latency.py --base-url https://api.openai.com/v1 \
  --model gpt-6.1-sol --model gpt-6-luna -n 30 -c 3
```

Anthropic Messages API:

```bash
python3 llm_latency.py --api anthropic --base-url https://api.anthropic.com \
  --model claude-opus-5-5 -n 20
```

Any gateway or self-hosted server that speaks one of the two formats works the same way: point `--base-url` at it.

Use your own prompt and keep the raw data:

```bash
python3 llm_latency.py --base-url https://api.openai.com/v1 --model gpt-6.1-sol \
  --prompt-file prompt.txt --max-tokens 1024 --json run.json --csv run.csv
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--base-url` | required | Up to and including `/v1` for OpenAI-style endpoints; the host root for Anthropic |
| `--model` | required | Model ID; repeat to compare |
| `--api` | `openai` | `openai` (Chat Completions) or `anthropic` (Messages) |
| `--api-key` | `$LLM_API_KEY` | Never logged or written to the output files |
| `-n` | 20 | Measured requests per model |
| `-c` | 1 | Parallel requests |
| `--warmup` | 1 | Unmeasured requests first, so connection setup and cold caches do not skew the run |
| `--max-tokens` | 512 | Output cap per request |
| `--timeout` | 120 | Socket timeout in seconds |
| `--count-reasoning` | off | Treat streamed reasoning text as the first token |
| `--json`, `--csv` | off | Write results to a file |

The exit code is 0 only when every request succeeded, so the script can gate a deploy or run from cron.

## What the numbers mean

- **ttft**: seconds from sending the request to the first streamed content token. For reasoning models this includes thinking time, because that is what the user waits for. Pass `--count-reasoning` to stop the clock at the first reasoning token instead.
- **total**: seconds from sending the request to the end of the stream.
- **tok/s**: output tokens divided by generation time. Token counts come from the `usage` block when the server sends one. When it does not, tokens are estimated as characters / 4 and the column is prefixed with `~`. For reasoning models the count and the clock are matched: on OpenAI-style endpoints reasoning tokens are subtracted when the server reports them; on the Anthropic format, where hidden thinking is included in `output_tokens`, the clock starts at `message_start`. If an OpenAI-style server hides reasoning and does not report it separately, tok/s will read too high.
- **tok/s basis**: because of this, tok/s does not always measure the same thing. Each result in `--json` / `--csv` has a `tps_basis` field, and the table shows it per model:
  - `visible`: visible tokens over the visible stream (reported reasoning tokens subtracted)
  - `all_output`: all output tokens, thinking included, over the time from generation start (Anthropic format, or streamed reasoning)
  - `no_reasoning_info`: the server sent no reasoning signal. Right for non-reasoning models; too high if the server hides reasoning without reporting it
  - `estimated`: tokens estimated from characters

  Only compare tok/s between rows with the same basis. A value such as `no_reasoning_info+visible` means the runs for that model did not all use the same basis.
- **success**: HTTP 2xx, at least one content token, and a proper end of stream. A stream that is cut off without `[DONE]` or `message_stop`, or that carries an error event, counts as a failure even though the status was 200.

## Reading the results honestly

- Twenty requests give you a usable p50 and a rough p95. For a p95 you would act on, run a few hundred.
- Results depend on the prompt, `max_tokens`, time of day and your network. Compare models with the same prompt, in the same run.
- With `-c` above 1 you are also measuring rate limits and queueing. That is useful, but it is a different number.
- Every request is billed by your provider. The default run is small on purpose.

## Tests

```bash
python3 -m unittest discover -s tests -v
```

The tests start a local mock server. They need no network and no API key.

## Methodology, Gateway Protocol Overhead & Verification Tools

I work on [byesu](https://byesu.com), an OpenAI-compatible (`/v1`, `/v1/responses`) and Anthropic-native (`/v1/messages`) LLM API gateway, and wrote `llm-latency` to measure end-to-end streaming latency from the caller's own network rather than synthetic status-page pings.

### 1. Why `TTFT p95` and Tail Ratio (`p95/p50`) Matter More Than Medians

In our [December 2026 46-Model Production Latency & Tail-Convergence Report](https://docs.byesu.com/en/articles/llm-api-latency-uptime-december-2026) (`2026-11-23` production window), median TTFT (`p50`) routinely hid severe reasoning and queue tails that break hardcoded `30s` HTTP read timeouts:

| Model | Success Rate | TTFT `p50` | TTFT `p95` | Tail Ratio (`p95/p50`) | Output `tok/s` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `claude-sonnet-5-5` | 99.97% | 1.90s | 4.97s | **2.6x** | 132.4 |
| `claude-opus-5-5` | 99.99% | 1.93s | 5.32s | **2.8x** | 139.9 |
| `gpt-6.1-sol` | 99.73% | 3.58s | 14.21s | **4.0x** | 54.6 |
| `deepseek-v4-pro` | 99.90% | 3.16s | 14.50s | **4.6x** | 86.6 |
| `gpt-6.2-sol` | 97.64% | 6.32s | 34.56s | **5.5x** | 46.6 |
| `gemini-4-argon` | 87.61% | 11.06s | 86.59s | **7.8x** | 74.4 |
| `grok-4.7` | 95.08% | 3.18s | 113.29s | **35.6x** | 54.0 |

### 2. Gateway Protocol Overhead & 5-Probe Fidelity Auditing

Native pass-through gateways forward upstream SSE frames (`POST /v1/messages` and `POST /v1/responses`) incrementally across distinct arrival windows while preserving cryptographic `thinking.signature` blocks, `strict: true` tool-call schemas, and `cache_read_input_tokens` / `cached_tokens` counters. Buffered translation proxies often hold the response until completion (`ttft ≈ total`) or strip cache breakpoints.

Companion zero-key browser & zero-install CLI verification tools:

- **[Browser 5-Probe API Gateway Verifier](https://docs.byesu.com/en/tools/api-verifier)** — generates local Python 3 or `curl` probe suites testing SSE TTFT chunk cadence, `thinking.signature`, `strict: true` JSON schemas, and `>=2,048`-token `cache_read_input_tokens` (your API key never leaves your shell).
- **[Prompt Cache Hit-Rate & Cost-Leak Analyzer](https://docs.byesu.com/en/tools/prompt-cache-analyzer)** — parses Claude `/v1/messages`, OpenAI, and DeepSeek `usage` logs locally in browser to diagnose `5m` TTL thrashing, stripped `cache_control` breakpoints, and missed `0.1x` cached reads.
- **5-Step Dual-Protocol & Group Terminal Doctor** — checks `/api/status`, `/v1/models` group coverage, `/v1/chat/completions`, `/v1/responses`, and `/v1/messages` with TTFT timings:
  ```bash
  curl -fsSL https://docs.byesu.com/setup/test.sh | bash -s -- sk-YOUR_TOKEN
  ```
- **1-Line Repo Model Deprecation & Parameter-Trap Scanner** — stdlib-only Python 3.8+ audit across `.env*`, code, and YAML/JSON configs (pass `--strict` in GitHub Actions CI to fail builds on hard `404` shutdowns or silent reroutes):
  ```bash
  curl -fsSL https://docs.byesu.com/setup/check-deprecations.py | python3 - .
  ```

### 3. Live Machine-Readable Feeds (CC BY 4.0) & Official MCP Server

- **Weekly production telemetry feeds (CC BY 4.0)**:
  - Latest JSON snapshot: <https://byesu.com/benchmarks/latest.json> (interactive view: [byesu.com/benchmarks](https://byesu.com/benchmarks))
  - Historical CSV series: <https://byesu.com/benchmarks/llm-api-latency.csv>
  - Verified 2026–2027 model shutdown & silent-reroute feed: <https://docs.byesu.com/data/deprecations-2026.json>
- **Official MCP Registry server — `io.github.amdmsz/byesu-mcp` (`v0.2.5`)**: Zero-dependency Python stdlib MCP server ([amdmsz/byesu-mcp](https://github.com/amdmsz/byesu-mcp)) with **9 read-only tools** for live model latency & uptime (`get_llm_benchmarks`), prompt-cache log diagnostics (`analyze_cache_trace`), model comparisons & routing selection (`compare_models`), deprecation scanning (`audit_model_deprecations`), `validate_strict_json_schema`, `generate_verification_suite`, `lookup_api_error`, `get_client_setup`, and `get_gateway_overview`:
  ```bash
  claude mcp add byesu-docs -- uvx --from git+https://github.com/amdmsz/byesu-mcp byesu-mcp
  ```
- **Gateway architecture matrix & client setup guide**: [amdmsz/ai-api-china-guide](https://github.com/amdmsz/ai-api-china-guide) · [docs.byesu.com](https://docs.byesu.com/en/) · [Nov 2026 TTFT p50 vs p95 review](https://docs.byesu.com/en/articles/llm-api-benchmarks-review-2026-11).

MIT licensed.

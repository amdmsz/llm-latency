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

## About & Related Open-Source Tools

I work on [byesu](https://byesu.com), an OpenAI-compatible (`/v1`) and Anthropic-native (`/v1/messages`) LLM API gateway, and wrote this to check latency from the client side.

- **Live weekly production dataset (CC BY 4.0 CSV & JSON)**: [byesu.com/benchmarks](https://byesu.com/benchmarks) — see our [December 2026 46-model production latency & tail-convergence report](https://docs.byesu.com/en/articles/llm-api-latency-uptime-december-2026) and [November 2026 TTFT p50 vs p95 analysis](https://docs.byesu.com/en/articles/llm-api-benchmarks-review-2026-11).
- **Zero-dependency read-only MCP server (`uvx`)**: [amdmsz/byesu-mcp](https://github.com/amdmsz/byesu-mcp) — query live benchmarks, 34 API error guides, and model comparisons directly inside Claude Code, Cursor, or Cline.
- **Gateway evaluation & client setup guide**: [amdmsz/ai-api-china-guide](https://github.com/amdmsz/ai-api-china-guide) · [docs.byesu.com](https://docs.byesu.com/en/).

MIT licensed.

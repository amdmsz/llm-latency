"""Tests run against a local mock server; no network and no API key needed.

    python3 -m unittest discover -s tests -v
"""
import io
import json
import os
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

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = body["model"]
        self.server.seen.append((self.path, dict(self.headers), body))
        if model == "broken":
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"upstream exploded"}}')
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

        time.sleep(FIRST_DELAY)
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
            usage = {"output_tokens": 40, "output_tokens_details": {"reasoning_tokens": 0}}
            if model == "resp-reasoner":
                usage = {"output_tokens": 540, "output_tokens_details": {"reasoning_tokens": 500}}
            self._sse(
                {"type": "response.completed", "response": {"usage": usage}},
                event="response.completed",
            )
            return

        if self.path.endswith("/messages"):
            self._sse({"type": "message_start", "message": {"usage": {"output_tokens": 1}}}, event="message_start")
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
            self._sse({"choices": [], "usage": {"completion_tokens": 40}})
        self._sse(raw=b"[DONE]")


class LatencyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
        cls.srv.seen = []
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.srv.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def req(self, model, api="openai", base=None, **kw):
        return L.one_request(api, base or self.base + "/v1", model, "hi", 64, "sk-test", 10, kw.get("reasoning", False))

    def test_version_is_0_3_0(self):
        self.assertEqual(L.__version__, "0.3.0")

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


if __name__ == "__main__":
    unittest.main()

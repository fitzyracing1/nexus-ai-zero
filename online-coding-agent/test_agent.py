#!/usr/bin/env python3
"""Offline tests for the Online Coding Agent. Stdlib only; no API keys and no live swarm needed.

Run: python3 -m unittest discover -s online-coding-agent -v
"""
import contextlib
import io
import json
import os
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import agent  # noqa: E402


def coder0():
    return {"name": "coder-0", "start_id": 0, "end_id": 99999, "size": 100000, "topic": 1}


class MockSwarmHandler(BaseHTTPRequestHandler):
    bots = 100000
    messages = []
    broadcasts = []

    def log_message(self, *args):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            return self._send(200, {"ok": True, "bots": self.bots, "running": True, "uptime_s": 10.0})
        if self.path == "/stats":
            return self._send(200, {"bots": self.bots, "threads": 2, "ticks": 100, "bot_ticks": 1000,
                                    "messages_sent": 50, "messages_delivered": 50, "messages_processed": 50,
                                    "messages_dropped": 0, "broadcasts": 0, "pending_inbox": 0,
                                    "rss_bytes": 4800000, "state_bytes": 2600000, "running": True})
        if self.path.startswith("/bots/"):
            bid = int(self.path.rsplit("/", 1)[1])
            if bid >= self.bots:
                return self._send(404, {"error": "no such bot"})
            roles = ["scout", "worker", "router", "coordinator"]
            return self._send(200, {"id": bid, "role": roles[bid % 4], "status": "idle", "topics": [1]})
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n) or b"{}")
        if self.path == "/message":
            MockSwarmHandler.messages.append(body)
            return self._send(200, {"queued": True, "to": body.get("to"), "payload": body.get("payload")})
        if self.path == "/broadcast":
            MockSwarmHandler.broadcasts.append(body)
            return self._send(200, {"queued": True, "topic": body.get("topic"), "payload": body.get("payload")})
        return self._send(404, {"error": "not found"})


class MockServerMixin:
    bots = 100000

    def start_mock(self):
        MockSwarmHandler.bots = self.bots
        MockSwarmHandler.messages = []
        MockSwarmHandler.broadcasts = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockSwarmHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def stop_mock(self):
        self.server.shutdown()
        self.server.server_close()


class PayloadEncodingTests(unittest.TestCase):
    def test_stage_payloads_are_big_endian_ascii(self):
        self.assertEqual(agent.stage_payload("PLAN"), int.from_bytes(b"PLAN", "big"))
        self.assertEqual(agent.stage_payload("PASS"), 0x50415353)
        self.assertEqual(agent.STAGES["FAIL"], int.from_bytes(b"FAIL", "big"))

    def test_short_names_are_zero_padded_and_long_names_truncated(self):
        self.assertEqual(agent.stage_payload("AB"), int.from_bytes(b"AB\0\0", "big"))
        self.assertEqual(agent.stage_payload("WRITER"), int.from_bytes(b"WRIT", "big"))

    def test_all_stages_fit_in_u32_and_are_distinct(self):
        vals = list(agent.STAGES.values())
        self.assertEqual(sorted(agent.STAGES), ["FAIL", "PASS", "PLAN", "TEST", "WRITE"])
        self.assertEqual(len(set(vals)), len(vals))
        for v in vals:
            self.assertTrue(0 <= v <= 0xFFFFFFFF)


class JsonExtractionTests(unittest.TestCase):
    spec = {"files": [{"path": "a.py", "content": "x = 1\n"}], "test_command": "python3 -m unittest", "notes": "ok"}

    def test_plain_json(self):
        self.assertEqual(agent.parse_json_reply(json.dumps(self.spec)), self.spec)

    def test_fenced_json(self):
        fence = chr(96) * 3
        self.assertEqual(agent.parse_json_reply(fence + "json\n" + json.dumps(self.spec) + "\n" + fence), self.spec)

    def test_json_surrounded_by_prose(self):
        text = "Here is the result:\n" + json.dumps(self.spec) + "\nDone."
        self.assertEqual(agent.parse_json_reply(text), self.spec)

    def test_invalid_json_raises(self):
        with self.assertRaises(ValueError):
            agent.parse_json_reply("no json here")


class PathSafetyTests(unittest.TestCase):
    def test_rejects_escape_paths(self):
        with tempfile.TemporaryDirectory() as d:
            for bad in ("../evil.py", "/etc/passwd", "a/../../b.py"):
                with self.assertRaises(ValueError, msg=bad):
                    agent.safe_join(d, bad)
            self.assertTrue(agent.safe_join(d, "pkg/ok.py").startswith(os.path.realpath(d)))


class ClusterConfigTests(unittest.TestCase):
    def test_bundled_registry_has_100k_coder0(self):
        c = agent.load_cluster("coder-0", os.path.join(HERE, "clusters.json"))
        self.assertEqual((c["start_id"], c["end_id"], c["size"], c["topic"]), (0, 99999, 100000, 1))

    def test_default_registry_lives_next_to_script(self):
        self.assertEqual(agent.DEFAULT_CLUSTERS_PATH, os.path.join(HERE, "clusters.json"))

    def test_unknown_cluster_exits(self):
        with self.assertRaises(SystemExit):
            agent.load_cluster("nope", os.path.join(HERE, "clusters.json"))

    def test_clamp_keeps_cluster_that_fits(self):
        c, note = agent.clamp_cluster(coder0(), 100000)
        self.assertIsNone(note)
        self.assertEqual(c["end_id"], 99999)

    def test_clamp_shrinks_cluster_larger_than_swarm(self):
        c = dict(coder0(), size=1000000, end_id=999999)
        c, note = agent.clamp_cluster(c, 100000)
        self.assertIsNotNone(note)
        self.assertEqual((c["end_id"], c["size"]), (99999, 100000))

    def test_clamp_on_large_swarms_is_unchanged(self):
        for bots in (1000000, 10000000, 102851317):
            c, note = agent.clamp_cluster(coder0(), bots)
            self.assertIsNone(note)
            self.assertEqual(c["end_id"], 99999)

    def test_cluster_starting_past_swarm_exits(self):
        with self.assertRaises(SystemExit):
            agent.clamp_cluster(dict(coder0(), start_id=200000), 100000)

    def test_slugify(self):
        self.assertEqual(agent.slugify("Write a Swarm Monitor!"), "write-a-swarm-monitor")
        self.assertEqual(agent.slugify("???"), "task")


class ClusterBoundsTests(MockServerMixin, unittest.TestCase):
    def setUp(self):
        self.start_mock()

    def tearDown(self):
        self.stop_mock()

    def test_in_cluster(self):
        s = agent.Swarm(self.url, coder0())
        self.assertTrue(s.in_cluster(0))
        self.assertTrue(s.in_cluster(99999))
        self.assertFalse(s.in_cluster(100000))
        self.assertFalse(s.in_cluster(-1))

    def test_refuses_message_outside_cluster(self):
        s = agent.Swarm(self.url, coder0())
        for outside in (100000, 1000000, 5_000_000):
            with self.assertRaises(ValueError):
                s.message(outside, "PLAN")
        self.assertEqual(MockSwarmHandler.messages, [], "no message may reach the swarm")

    def test_allows_message_inside_cluster(self):
        s = agent.Swarm(self.url, coder0())
        with contextlib.redirect_stdout(io.StringIO()):
            s.message(42, "WRITE")
        self.assertEqual(MockSwarmHandler.messages, [{"to": 42, "payload": agent.STAGES["WRITE"]}])

    def test_samples_only_inside_cluster(self):
        s = agent.Swarm(self.url, dict(coder0(), start_id=10, end_id=19, size=10))
        sampled = s.sample_bots()
        self.assertTrue(sampled)
        for b in sampled:
            self.assertTrue(10 <= int(b["id"]) <= 19)


class EndToEndMockTests(MockServerMixin, unittest.TestCase):
    """Run main() against the mock swarm with a stubbed LLM: offline, no API keys."""
    bots = 100000

    def setUp(self):
        self.start_mock()
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.stop_mock()
        self.tmp.cleanup()

    def run_agent(self, extra=()):
        reply = json.dumps({
            "files": [{"path": "hello.py", "content": "def hello():\n    return 'hi'\n"},
                      {"path": "test_hello.py", "content":
                       "import unittest\nfrom hello import hello\n\n"
                       "class T(unittest.TestCase):\n    def test_hi(self):\n        self.assertEqual(hello(), 'hi')\n"}],
            "test_command": "python3 -m unittest -q",
            "notes": "stub"})
        out = os.path.join(self.tmp.name, "out")
        prov = {"provider": "stub", "base": "http://127.0.0.1:9", "key_env": "STUB_KEY", "model": "stub",
                "available_models": ["stub"]}
        argv = ["write hello", "--cluster", "coder-0", "--swarm-url", self.url, "--out", out, *extra]
        buf = io.StringIO()
        with mock.patch.object(agent, "pick_provider", return_value=prov), \
                mock.patch.object(agent, "call_llm", return_value=(reply, {"seconds": 0})), \
                mock.patch.object(agent.time, "sleep"), \
                mock.patch.dict(os.environ, {"XAI_API_KEY": "", "OPENAI_API_KEY": ""}), \
                contextlib.redirect_stdout(buf):
            rc = agent.main(argv)
        return rc, out, buf.getvalue()

    def test_full_run_passes_and_stays_in_cluster(self):
        rc, out, log = self.run_agent()
        self.assertEqual(rc, 0, log)
        self.assertTrue(os.path.exists(os.path.join(out, "hello.py")))
        with open(os.path.join(out, "run_report.json")) as fh:
            report = json.load(fh)
        self.assertTrue(report["passed"])
        self.assertEqual(report["cluster"]["end_id"], 99999)
        self.assertTrue(MockSwarmHandler.messages, "stage signals should be sent")
        for m in MockSwarmHandler.messages:
            self.assertTrue(0 <= m["to"] <= 99999)
        self.assertEqual(MockSwarmHandler.broadcasts, [], "direct-only mode sends no broadcasts")
        stages = {m["payload"] for m in MockSwarmHandler.messages}
        self.assertTrue({agent.STAGES[s] for s in ("PLAN", "WRITE", "TEST", "PASS")} <= stages)

    def test_default_out_dir_is_generated_slug(self):
        cwd = os.getcwd()
        os.chdir(self.tmp.name)
        try:
            reply = json.dumps({"files": [{"path": "x.py", "content": "x = 1\n"}],
                                "test_command": "python3 -c 'pass'", "notes": ""})
            prov = {"provider": "stub", "base": "", "key_env": "STUB_KEY", "model": "stub", "available_models": []}
            with mock.patch.object(agent, "pick_provider", return_value=prov), \
                    mock.patch.object(agent, "call_llm", return_value=(reply, {})), \
                    mock.patch.object(agent.time, "sleep"), \
                    contextlib.redirect_stdout(io.StringIO()):
                rc = agent.main(["Write hello", "--cluster", "coder-0", "--swarm-url", self.url])
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.isdir(os.path.join(self.tmp.name, "generated", "write-hello")))
        finally:
            os.chdir(cwd)

    def test_unreachable_swarm_exits_cleanly(self):
        with self.assertRaises(SystemExit) as cm, contextlib.redirect_stdout(io.StringIO()):
            agent.main(["t", "--cluster", "coder-0", "--swarm-url", "http://127.0.0.1:9"])
        self.assertIn("cannot reach the swarm", str(cm.exception))


class ClampInRunTests(MockServerMixin, unittest.TestCase):
    """A 100k coder-0 on a 50k swarm is clamped to the last live bot."""
    bots = 50000

    def setUp(self):
        self.start_mock()
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.stop_mock()
        self.tmp.cleanup()

    def test_run_clamps_cluster_to_swarm_size(self):
        rc, out, log = EndToEndMockTests.run_agent(self)
        self.assertEqual(rc, 0, log)
        self.assertIn("clamped", log)
        with open(os.path.join(out, "run_report.json")) as fh:
            report = json.load(fh)
        self.assertEqual(report["cluster"]["end_id"], 49999)
        self.assertTrue(MockSwarmHandler.messages)
        for m in MockSwarmHandler.messages:
            self.assertTrue(0 <= m["to"] <= 49999)


if __name__ == "__main__":
    unittest.main()

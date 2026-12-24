#!/usr/bin/env python3
"""Online Coding Agent for Nexus AI Zero (max-bots): a coding agent wired to a live swarm.

Usage:
  python3 online-coding-agent/agent.py "<coding task>" [--cluster coder-0] [--out DIR]
                                      [--swarm-url URL] [--model MODEL] [--max-repairs 3]

Portable: Python 3 standard library only, no hardcoded paths. The cluster registry defaults
to clusters.json next to this script, output defaults to ./generated/<task-slug>, and the
chosen cluster is clamped to the live swarm's bot count, so it works on a 100k, 1m, 10m or
auto-max swarm.

Flow:
  1. Read /health + /stats from the live swarm, sample live bots across different roles.
  2. Broadcast the PLAN stage signal, then ask the LLM (xAI, falling back to OpenAI) for
     structured JSON: {"files": [{"path", "content"}], "test_command": "..."}.
  3. Broadcast WRITE, write files into the output dir, broadcast TEST, run test_command.
  4. On failure, send the failing output back to the LLM for up to --max-repairs repairs.
  5. Broadcast PASS/FAIL, send a direct message to each sampled bot, write run_report.json.

Stdlib only. API keys are read from the environment and never printed or logged.
"""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CLUSTERS_PATH = os.path.join(SCRIPT_DIR, "clusters.json")


def slugify(text, max_len=48):
    """Turn a task prompt into a short, filesystem-safe directory name."""
    slug = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    slug = slug[:max_len].strip("-")
    return slug or "task"


def stage_payload(name):
    """Encode a stage name as a u32 payload (first 4 ASCII bytes, big-endian)."""
    return int.from_bytes(name.encode("ascii")[:4].ljust(4, b"\0"), "big")


STAGES = {s: stage_payload(s) for s in ("PLAN", "WRITE", "TEST", "PASS", "FAIL")}


def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def load_registry(path=DEFAULT_CLUSTERS_PATH):
    try:
        with open(path) as fh:
            return json.load(fh)
    except FileNotFoundError:
        raise SystemExit(f"cluster registry not found: {path}")
    except json.JSONDecodeError as e:
        raise SystemExit(f"cluster registry {path} is not valid JSON: {e}")


def load_cluster(name, path=DEFAULT_CLUSTERS_PATH, registry=None):
    reg = registry if registry is not None else load_registry(path)
    c = reg.get("clusters", {}).get(name)
    if c is None:
        raise SystemExit(f"unknown cluster {name!r}; known: {sorted(reg.get('clusters', {}))}")
    c = dict(c)
    c.setdefault("start_id", 0)
    if "size" not in c:
        if "end_id" not in c:
            raise SystemExit(f"cluster {name!r} needs 'size' or 'end_id'")
        c["size"] = int(c["end_id"]) - int(c["start_id"]) + 1
    c.setdefault("topic", 0)
    return c


def clamp_cluster(cluster, bots):
    """Validate a cluster against the live swarm size and clamp its end to the last live bot.

    Returns (cluster, note). Raises SystemExit if the cluster starts outside the swarm or
    has a non-positive size, so the same registry works on 100k, 1m, 10m or auto-max swarms.
    """
    start = int(cluster["start_id"])
    size = int(cluster["size"])
    if start < 0 or size <= 0:
        raise SystemExit(f"invalid cluster {cluster.get('name')!r}: start_id={start}, size={size}")
    if bots is not None and start >= bots:
        raise SystemExit(f"cluster {cluster.get('name')!r} starts at bot {start}, but the swarm "
                         f"only has {bots} bots; lower start_id or run a bigger swarm")
    end = start + size - 1
    note = None
    if bots is not None and end >= bots:
        note = f"cluster end {end} is past the last live bot {bots - 1}; clamped to {bots - 1}"
        end = bots - 1
    cluster["start_id"], cluster["end_id"], cluster["size"] = start, end, end - start + 1
    return cluster, note


class Swarm:
    def __init__(self, base, cluster=None):
        self.base = base.rstrip("/")
        self.log = []
        self.cluster = cluster  # {"name", "start_id", "end_id", "size", "topic"} or None

    def in_cluster(self, bot_id):
        if not self.cluster:
            return True
        return self.cluster["start_id"] <= bot_id <= self.cluster["end_id"]

    def _req(self, method, path, body=None, timeout=10):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())

    def get(self, path):
        return self._req("GET", path)

    def broadcast(self, stage, topic=0):
        payload = STAGES[stage]
        resp = self._req("POST", "/broadcast", {"topic": topic, "payload": payload})
        entry = {"type": "broadcast", "stage": stage, "topic": topic, "payload": payload,
                 "payload_ascii": stage, "response": resp, "at": now_iso()}
        self.log.append(entry)
        print(f"[swarm] broadcast {stage} (payload {payload}) on topic {topic}: {resp}")
        return entry

    def message(self, to, stage):
        if not self.in_cluster(to):
            raise ValueError(f"refusing to message bot {to}: outside cluster {self.cluster['name']}")
        payload = STAGES[stage]
        resp = self._req("POST", "/message", {"to": to, "payload": payload})
        entry = {"type": "direct_message", "stage": stage, "to": to, "payload": payload,
                 "payload_ascii": stage, "response": resp, "at": now_iso()}
        self.log.append(entry)
        print(f"[swarm] message to bot {to}: {stage} (payload {payload}): {resp}")
        return entry

    def sample_bots(self, want=4, scan=48, cluster_samples=8):
        """Sample live bots, preferring distinct roles. Restricted to the cluster's ID range."""
        if self.cluster:
            start, end = self.cluster["start_id"], self.cluster["end_id"]
            span = end - start + 1
            # /bots/{id} inspection quiesces the swarm (~2 s each here), so probe only a few IDs:
            # the first 8 IDs of the cluster plus evenly spaced IDs across its range.
            ids = sorted(set(range(start, min(end + 1, start + 8))) |
                         {start + (span * k) // cluster_samples for k in range(cluster_samples)})
            ids = ids[:24]
        else:
            ids = list(range(scan))
        seen_roles = {}
        others = []
        for i in ids:
            try:
                b = self.get(f"/bots/{i}")
            except Exception:
                break
            role = b.get("role")
            if role not in seen_roles:
                seen_roles[role] = b
            else:
                others.append(b)
            if len(seen_roles) >= want and i > 32:
                break
        picked = list(seen_roles.values())
        for b in others:
            if len(picked) >= want:
                break
            picked.append(b)
        return picked[:max(want, len(seen_roles))]


def swarm_summary(stats, health):
    bots = stats.get("bots") or 1
    return {
        "bots": stats.get("bots"),
        "running": stats.get("running"),
        "uptime_s": health.get("uptime_s"),
        "ticks": stats.get("ticks"),
        "bot_ticks": stats.get("bot_ticks"),
        "messages_sent": stats.get("messages_sent"),
        "messages_delivered": stats.get("messages_delivered"),
        "messages_dropped": stats.get("messages_dropped"),
        "broadcasts": stats.get("broadcasts"),
        "pending_inbox": stats.get("pending_inbox"),
        "rss_bytes": stats.get("rss_bytes"),
        "bytes_per_bot_rss": round((stats.get("rss_bytes") or 0) / bots, 2),
        "threads": stats.get("threads"),
    }


PROVIDERS = [
    ("xai", "XAI_API_KEY", "https://api.x.ai/v1", ["grok-code-fast-1", "grok-3-fast", "grok-4.20-0309-non-reasoning", "grok-4.5", "grok-4.7"]),
    ("openai", "OPENAI_API_KEY", "https://api.openai.com/v1", ["gpt-5", "gpt-4.1", "gpt-4o"]),
]


LLM_TIMEOUT = 60  # socket timeout (seconds) for LLM calls


def _api(method, url, key, body=None, timeout=None):
    timeout = timeout or LLM_TIMEOUT
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": "Bearer " + key, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def pick_provider(preferred_model=None):
    errors = []
    for name, env, base, prefs in PROVIDERS:
        key = os.environ.get(env)
        if not key:
            errors.append(f"{name}: {env} not set")
            continue
        try:
            models = [m.get("id") for m in _api("GET", base + "/models", key ).get("data", [])]
        except Exception as e:
            errors.append(f"{name}: model list failed ({type(e).__name__}: {getattr(e, 'code', '')})")
            continue
        if preferred_model:
            if preferred_model in models:
                return {"provider": name, "base": base, "key_env": env, "model": preferred_model,
                        "available_models": models}
            errors.append(f"{name}: {preferred_model} not available")
            continue
        for p in prefs:
            if p in models:
                return {"provider": name, "base": base, "key_env": env, "model": p, "available_models": models}
        chat = [m for m in models if m and "imagine" not in m]
        if chat:
            return {"provider": name, "base": base, "key_env": env, "model": sorted(chat)[-1],
                    "available_models": models}
    raise SystemExit("No usable LLM provider: " + "; ".join(errors))


SYSTEM_PROMPT = """You are a senior software engineer coding agent. You are wired to a live
Nexus AI Zero (max-bots) swarm; the live swarm state and stage signals are given as context.
Produce complete, real, working, production-quality code. Never produce stubs, placeholders,
TODOs, or pseudocode. Use only the language's standard library unless told otherwise.

Respond with ONLY a JSON object (no markdown fences, no prose) of this exact shape:
{
  "files": [{"path": "relative/path.py", "content": "full file contents"}],
  "test_command": "shell command run inside the output directory that exits 0 iff the code works",
  "notes": "short explanation"
}
Paths must be relative and stay inside the output directory. When repairing, return the full
contents of every file that must change (complete files, not diffs)."""


def call_llm(prov, messages):
    key = os.environ[prov["key_env"]]
    body = {"model": prov["model"], "messages": messages, "response_format": {"type": "json_object"}}
    t0 = time.time()
    try:
        resp = _api("POST", prov["base"] + "/chat/completions", key, body)
    except urllib.error.HTTPError as e:
        if e.code == 400:  # provider may not accept response_format
            body.pop("response_format", None)
            resp = _api("POST", prov["base"] + "/chat/completions", key, body)
        else:
            raise
    text = resp["choices"][0]["message"]["content"]
    return text, {"seconds": round(time.time() - t0, 2), "usage": resp.get("usage", {}),
                  "model_reported": resp.get("model")}


def parse_json_reply(text):
    t = text.strip()
    fence = chr(96) * 3
    if t.startswith(fence):
        t = re.sub(r"^" + fence + r"[a-zA-Z]*\s*", "", t)
        t = re.sub(r"\s*" + fence + r"$", "", t)
    try:
        return json.loads(t)
    except json.JSONDecodeError:
        start, end = t.find("{"), t.rfind("}")
        return json.loads(t[start:end + 1])


def safe_join(root, rel):
    if os.path.isabs(rel) or ".." in rel.replace("\\", "/").split("/"):
        raise ValueError(f"unsafe path from model: {rel}")
    full = os.path.realpath(os.path.join(root, rel))
    if not full.startswith(os.path.realpath(root) + os.sep):
        raise ValueError(f"path escapes output dir: {rel}")
    return full


def write_files(out_dir, files):
    written = []
    for f in files:
        path = safe_join(out_dir, f["path"])
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(f["content"])
        written.append(path)
        print(f"[write] {path} ({len(f['content'])} bytes)")
    return written


ALLOWED_TEST_BINS = ("python", "python3", "pytest")


def run_tests(out_dir, cmd, timeout):
    parts = shlex.split(cmd)
    if parts and parts[0] == "python":
        parts[0] = sys.executable or "python3"  # this box has no `python` binary
    bad = (not parts or os.path.basename(parts[0]) not in ALLOWED_TEST_BINS
           or re.search(r"[;&|`$><]", cmd) is not None)
    if bad:
        return {"command": cmd, "returncode": 2, "passed": False, "stdout": "",
                "stderr": "refused: test command must be a single plain python/pytest invocation"}
    env = dict(os.environ)
    for k in ("XAI_API_KEY", "OPENAI_API_KEY"):
        env.pop(k, None)  # generated code never sees the keys
    t0 = time.time()
    try:
        p = subprocess.run(parts, cwd=out_dir, capture_output=True, text=True, timeout=timeout, env=env)
        rc, out, err = p.returncode, p.stdout, p.stderr
    except OSError as e:
        rc, out, err = 127, "", f"could not run test command: {e}"
    except subprocess.TimeoutExpired as e:
        rc = 124
        out = e.stdout if isinstance(e.stdout, str) else ""
        err = f"timed out after {timeout}s"
    res = {"command": cmd, "returncode": rc, "passed": rc == 0, "seconds": round(time.time() - t0, 2),
           "stdout": out[-20000:], "stderr": err[-20000:]}
    print(f"[test] $ {cmd} -> exit {rc}")
    for line in (err or out).strip().splitlines()[-15:]:
        print("       " + line)
    return res


def snapshot_files(out_dir):
    info = []
    for dirpath, _, names in os.walk(out_dir):
        if "__pycache__" in dirpath:
            continue
        for n in sorted(names):
            if n == "run_report.json":
                continue
            p = os.path.join(dirpath, n)
            with open(p, "rb") as fh:
                data = fh.read()
            lines = data.count(b"\n") + (0 if (not data or data.endswith(b"\n")) else 1)
            info.append({"path": p, "bytes": len(data), "lines": lines})
    return info


def main(argv=None):
    ap = argparse.ArgumentParser(description="Coding agent wired to a live max-bots swarm")
    ap.add_argument("task", help="coding task prompt")
    ap.add_argument("--out", default=None, help="output directory (default: ./generated/<task-slug>)")
    ap.add_argument("--swarm-url", default=None,
                    help="swarm HTTP URL (default: swarm_url from clusters.json, else http://127.0.0.1:8787)")
    ap.add_argument("--clusters", default=DEFAULT_CLUSTERS_PATH,
                    help="cluster registry JSON (default: clusters.json next to this script)")
    ap.add_argument("--model", default=None, help="force a model id")
    ap.add_argument("--max-repairs", type=int, default=3)
    ap.add_argument("--timeout", type=int, default=300, help="test command timeout seconds")
    ap.add_argument("--topic", type=int, default=None, help="cluster topic for stage broadcasts (default: cluster's topic)")
    ap.add_argument("--cluster", default=None, help="cluster name from clusters.json (e.g. coder-0)")
    ap.add_argument("--start-id", type=int, default=None, help="cluster start bot ID (overrides registry)")
    ap.add_argument("--size", type=int, default=None, help="cluster size in bots (overrides registry)")
    ap.add_argument("--direct-only", dest="direct_only", action="store_true", default=None,
                    help="send stage signals only as direct POST /message to sampled cluster bots (default with --cluster)")
    ap.add_argument("--cluster-broadcast", dest="direct_only", action="store_false",
                    help="also POST /broadcast stage signals on the cluster topic")
    ap.add_argument("--llm-timeout", type=int, default=60, help="LLM socket timeout seconds")
    args = ap.parse_args(argv)

    out_dir = os.path.abspath(args.out or os.path.join("generated", slugify(args.task)))

    global LLM_TIMEOUT
    LLM_TIMEOUT = args.llm_timeout
    registry = load_registry(args.clusters) if os.path.exists(args.clusters) else {}
    if args.swarm_url is None:
        args.swarm_url = registry.get("swarm_url") or "http://127.0.0.1:8787"
    cluster = None
    if args.cluster:
        cluster = load_cluster(args.cluster, registry=registry)
        cluster["name"] = args.cluster
    elif args.start_id is not None or args.size is not None:
        cluster = {"name": "adhoc", "start_id": 0, "size": 100000, "topic": 1}
    if cluster is not None:
        if args.start_id is not None:
            cluster["start_id"] = args.start_id
        if args.size is not None:
            cluster["size"] = args.size
        cluster["end_id"] = cluster["start_id"] + cluster["size"] - 1
        if args.topic is not None:
            cluster["topic"] = args.topic
    direct_only = args.direct_only if args.direct_only is not None else (cluster is not None)
    topic = args.topic if args.topic is not None else (cluster["topic"] if cluster else 0)
    swarm = Swarm(args.swarm_url, cluster)
    try:
        health0, stats0 = swarm.get("/health"), swarm.get("/stats")
    except Exception as e:
        raise SystemExit(f"cannot reach the swarm at {args.swarm_url} ({type(e).__name__}: {e}); "
                         "start it with: max-bots serve --bots 100k --port 8787")
    live_bots = stats0.get("bots") or health0.get("bots")
    if cluster is not None:
        cluster, note = clamp_cluster(cluster, live_bots)
        if note:
            print(f"[cluster] {note}")
    os.makedirs(out_dir, exist_ok=True)
    report = {"agent": os.path.abspath(__file__), "task": args.task, "out_dir": out_dir,
              "swarm_url": args.swarm_url, "started_at": now_iso(), "iterations": [],
              "cluster": cluster, "signal_mode": "direct-only" if direct_only else "cluster-broadcast+direct"}

    sampled = swarm.sample_bots()
    assert all(swarm.in_cluster(int(b["id"])) for b in sampled), "sampled bot outside cluster"
    if cluster:
        print(f"[cluster] {cluster['name']}: bots {cluster['start_id']}..{cluster['end_id']} "
              f"(size {cluster['size']}), topic {cluster['topic']}, mode={'direct-only' if direct_only else 'broadcast'}")
    report["swarm_before"] = {"health": health0, "stats": stats0, "summary": swarm_summary(stats0, health0)}
    report["sampled_bots"] = sampled
    print(f"[swarm] connected: {health0}")
    print(f"[swarm] stats before: {json.dumps(swarm_summary(stats0, health0))}")
    for b in sampled:
        print(f"[swarm] sampled bot {b.get('id')} role={b.get('role')} status={b.get('status')} topics={b.get('topics')}")

    prov = pick_provider(args.model)
    report["llm"] = {"provider": prov["provider"], "model": prov["model"],
                     "available_models": prov["available_models"]}
    print(f"[llm] provider={prov['provider']} model={prov['model']}")

    ctx = {"swarm_url": args.swarm_url, "health": health0, "stats": stats0,
           "sampled_bots": sampled, "stage_payloads_u32": STAGES,
           "cluster": cluster}
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": "LIVE SWARM CONTEXT (JSON):\n" + json.dumps(ctx, indent=1) +
         "\n\nCODING TASK:\n" + args.task +
         "\n\nThe live swarm is reachable at " + args.swarm_url +
         "; tests may perform read-only live checks (GET /health, /stats, /bots/{id}) but must not "
         "stop, pause, scale, or shut down the swarm, and must not broadcast or send messages."
         "\n\nMAX-BOTS HTTP API FACTS (authoritative): GET /health -> {ok,bots,running,uptime_s}; "
         "GET /stats -> {bots,threads,ticks,bot_ticks,messages_sent,messages_delivered,messages_processed,"
         "messages_dropped,rss_bytes,state_bytes,running,...}; GET /bots/{id} -> {id,shard,role,status,energy,"
         "health,last_action,memory,goal,task_result,inbox_pending,outbox_count,topics,inbox}; there is NO "
         "GET /bots list endpoint (404). POST /message JSON body {'to': <bot id>, 'payload': <u32 int>, "
         "'from': <optional int>, 'kind': <optional str>} -> {queued,to,payload}. POST /broadcast JSON body "
         "{'topic': <int>, 'payload': <u32 int>} -> {queued,topic,payload}. Payloads are integers, not strings. "
         "Each GET /bots/{id} takes about 2 seconds. Throughput means rates computed from the difference between "
         "two /stats snapshots divided by elapsed seconds (or cumulative counters divided by uptime_s), never a "
         "cumulative counter divided by an arbitrary interval. Tests must mock the network for send/broadcast and "
         "must never POST to the live swarm. Use `python3` (there is no `python` binary)."},
    ]

    def signal(stage):
        if direct_only:
            for b in sampled:
                swarm.message(int(b["id"]), stage)
        else:
            swarm.broadcast(stage, topic)
            for b in sampled:
                swarm.message(int(b["id"]), stage)

    signal("PLAN")
    passed = False
    test_cmd = None
    attempt = 0
    while attempt <= args.max_repairs:
        label = "initial" if attempt == 0 else f"repair-{attempt}"
        print(f"[llm] requesting code ({label}) ...", flush=True)
        it = {"iteration": attempt, "label": label, "started_at": now_iso()}
        text = None
        try:
            text, meta = call_llm(prov, messages)
            it["llm"] = meta
            spec = parse_json_reply(text)
            if not isinstance(spec, dict):
                raise ValueError("model reply is not a JSON object")
        except Exception as e:
            it["error"] = f"{type(e).__name__}: {e}"
            print(f"[llm] error: {it['error']}")
            report["iterations"].append(it)
            if text is not None:
                messages.append({"role": "assistant", "content": text})
            messages.append({"role": "user", "content": "Your reply could not be parsed as the required JSON object. Reply again with ONLY the JSON object."})
            attempt += 1
            continue
        files = spec.get("files") or []
        if spec.get("test_command"):
            test_cmd = spec["test_command"]
        it["test_command"] = test_cmd
        it["notes"] = spec.get("notes")
        signal("WRITE")
        try:
            it["files_written"] = write_files(out_dir, files)
        except Exception as e:
            it["files_written"] = []
            it["error"] = f"write failed: {e}"
        signal("TEST")
        if not test_cmd:
            res = {"command": None, "returncode": 2, "passed": False, "stdout": "", "stderr": "no test_command provided"}
        elif "error" in it:
            res = {"command": test_cmd, "returncode": 2, "passed": False, "stdout": "", "stderr": it["error"]}
        else:
            res = run_tests(out_dir, test_cmd, args.timeout)
        it["test"] = res
        report["iterations"].append(it)
        if res.get("passed"):
            passed = True
            break
        messages.append({"role": "assistant", "content": text})
        messages.append({"role": "user", "content":
                         "The tests FAILED. Fix the code and return the full JSON again with complete "
                         "contents of changed files.\nTEST COMMAND: " + str(test_cmd) +
                         "\nEXIT CODE: " + str(res.get("returncode")) +
                         "\nSTDOUT:\n" + res.get("stdout", "")[-8000:] +
                         "\nSTDERR:\n" + res.get("stderr", "")[-8000:]})
        attempt += 1

    final_stage = "PASS" if passed else "FAIL"
    if direct_only:
        signal(final_stage)
    else:
        swarm.broadcast(final_stage, topic)
        for b in sampled:
            swarm.message(int(b["id"]), final_stage)

    time.sleep(1.0)
    health1, stats1 = swarm.get("/health"), swarm.get("/stats")
    report["swarm_after"] = {"health": health1, "stats": stats1, "summary": swarm_summary(stats1, health1)}
    report["sampled_bots_after"] = []
    for b in sampled:
        try:
            report["sampled_bots_after"].append(swarm.get(f"/bots/{b['id']}"))
        except Exception:
            pass
    report["swarm_injections"] = swarm.log
    dt = max(1e-9, (health1.get("uptime_s") or 0) - (health0.get("uptime_s") or 0))
    report["swarm_delta"] = {
        "uptime_s": round(dt, 3),
        "ticks": stats1["ticks"] - stats0["ticks"],
        "bot_ticks": stats1["bot_ticks"] - stats0["bot_ticks"],
        "messages_delivered": stats1["messages_delivered"] - stats0["messages_delivered"],
        "messages_dropped_after": stats1["messages_dropped"],
        "ticks_per_sec": round((stats1["ticks"] - stats0["ticks"]) / dt, 3),
        "bot_ticks_per_sec": round((stats1["bot_ticks"] - stats0["bot_ticks"]) / dt),
        "messages_per_sec": round((stats1["messages_delivered"] - stats0["messages_delivered"]) / dt),
    }
    report["passed"] = passed
    report["files"] = snapshot_files(out_dir)
    report["finished_at"] = now_iso()
    rp = os.path.join(out_dir, "run_report.json")
    with open(rp, "w") as fh:
        json.dump(report, fh, indent=2)
    print(f"[report] {rp}")
    print(f"[result] {'PASS' if passed else 'FAIL'} after {len(report['iterations'])} iteration(s)")
    print(f"[swarm] after: {json.dumps(report['swarm_after']['summary'])}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())

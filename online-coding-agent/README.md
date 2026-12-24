# Online Coding Agent

A coding agent that runs on top of your own [Nexus AI Zero (max-bots)](../README.md) swarm.
It reads live swarm state, signals a **cluster** of bots (a contiguous bot-ID range such as
`coder-0`) with `PLAN` / `WRITE` / `TEST` / `PASS` / `FAIL` stage messages, asks an LLM
(xAI, falling back to OpenAI) for code plus tests, writes the files, runs the tests, and
feeds failures back to the model for repairs. A receipt is written to `run_report.json`.

- **Zero dependencies:** Python 3 standard library only, and `max-bots` itself has none.
- **Portable:** no hardcoded paths. The cluster registry defaults to `clusters.json` next to
  `agent.py`, and output defaults to `./generated/<task-slug>`.
- **Any swarm size:** works with `100k`, `1m`, `10m` or `auto-max` swarms. If the chosen
  cluster extends past the last live bot, it is clamped to the swarm size; if it starts past
  the last live bot, the agent stops with a clear error.
- **Cluster isolation:** in cluster mode the agent only samples and messages bots inside its
  cluster and refuses to message any bot outside it. The default signal mode is direct-only
  (no broadcasts); `--cluster-broadcast` also broadcasts on the cluster topic.
- **Keys stay private:** `XAI_API_KEY` / `OPENAI_API_KEY` are read from the environment,
  never printed or logged, and are stripped from the environment of generated test runs.

## Quickstart

1. Start your swarm's HTTP server:

   ```sh
   cargo build --release
   ./target/release/max-bots serve --bots 100k --port 8787
   ```

2. Set your API key (xAI, or `OPENAI_API_KEY` as a fallback):

   ```sh
   export XAI_API_KEY=...
   ```

3. Give the agent a coding task on the `coder-0` cluster:

   ```sh
   python3 online-coding-agent/agent.py "Write a Python module that polls GET /stats and prints bots and dropped messages" --cluster coder-0
   ```

Generated files and `run_report.json` land in `./generated/<task-slug>` (or `--out DIR`).
The exit code is `0` when the generated tests pass.

## Clusters

`clusters.json` ships with one starter cluster that fits even a 100k swarm:

```json
{
  "coder-0": { "start_id": 0, "end_id": 99999, "size": 100000, "topic": 1, "mode": "direct-only" }
}
```

On larger swarms (`1m`, `10m`, `auto-max`) you can expand it, for example to a 1M-bot
`coder-0` with `"size": 1000000, "end_id": 999999`, and add more clusters on
non-overlapping ID ranges. Pick a different registry with `--clusters PATH`, or define an
ad-hoc range with `--start-id N --size N`.

## Options

| option | meaning |
|---|---|
| `--cluster NAME` | cluster from `clusters.json` (e.g. `coder-0`) |
| `--clusters PATH` | cluster registry (default: `clusters.json` next to `agent.py`) |
| `--out DIR` | output directory (default: `./generated/<task-slug>`) |
| `--swarm-url URL` | swarm HTTP URL (default: `swarm_url` in `clusters.json`, else `http://127.0.0.1:8787`) |
| `--model ID` | force a specific model |
| `--max-repairs N` | repair attempts after failing tests (default 3) |
| `--timeout SEC` | test command timeout (default 300) |
| `--start-id N`, `--size N` | override the cluster range, or define an ad-hoc cluster |
| `--cluster-broadcast` | also broadcast stage signals on the cluster topic |
| `--topic N` | topic for stage broadcasts |

## Safety

The agent runs the model's `test_command` only if it is a single plain `python`/`python3`/`pytest`
invocation (no shell operators), and model file paths must stay inside the output directory.
Generated tests are told to use the live swarm read-only and never to stop, pause, scale or
shut it down. Keep `max-bots` bound to localhost; it has no built-in authentication.

## Tests

```sh
python3 -m unittest discover -s online-coding-agent -v
```

The suite runs fully offline against a mock swarm HTTP server with a stubbed LLM, so it
needs no API keys and no running swarm. It covers cluster bounds enforcement, stage payload
encoding, structured JSON extraction, path safety, cluster clamping and full agent runs.

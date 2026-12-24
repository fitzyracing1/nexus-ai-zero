# max-bots

A maximum-density autonomous bot swarm engine written in Rust with **zero dependencies**.
Every bot is an independently addressable, stateful entity (role, energy, health, status,
memory registers, goal, task result, inbox) that acts on every tick: it reads its inbox,
updates its state, decides, and sends messages to other bots.

## Architecture

- **Structure-of-arrays storage.** Each piece of bot state lives in its own flat column
  (`Vec<u8>`, `Vec<u32>`, ...), so the hot loop streams memory sequentially.
- **Sharding.** Bots are split into contiguous shards, one per worker thread. Each worker is
  pinned to a CPU. The shard that owns a bot is the only thread that mutates that bot.
- **Bulk-synchronous ticks.** Messages a bot sends during tick *t* are delivered at the start
  of tick *t+1*. They travel through per-(source, destination) double buffers, and a barrier
  separates the ticks. The hot loop takes no locks and makes no allocations. The result is
  deterministic: the same state for any thread count.
- **Inbox.** Each bot has an intrusive linked list of 16-byte message nodes drawn from a
  per-shard pool with a free list. An inbox holds at most 255 messages; anything beyond that
  is dropped and counted.
- **Roles.** Scouts gossip to neighbours, workers carry out tasks and report results,
  routers forward and answer pings, and coordinators assign tasks (unicast by default, or a
  topic broadcast with `--coord-broadcast`).
- **Topologies.** `ring`, `smallworld` (default) and `random`.
- **Control plane.** Workers park between runs. Whether to continue or stop is decided once
  per tick boundary by the barrier leader and read by every worker after the barrier, so
  workers can never disagree about leaving the loop. Inspectors (`inspect`, `stats`) take a
  writer-preferring gate: while an inspector is waiting, workers yield before they take the
  gate again. Together these rules make `--seconds`, `pause`/`resume` and concurrent
  inspection deadlock-free and starvation-free.
- **HTTP server.** A minimal HTTP/1.1 server with no dependencies.

## Per-bot memory layout (26 bytes structural)

| column | type | bytes | meaning |
|---|---|---|---|
| role | u8 | 1 | scout / worker / router / coordinator |
| energy | u8 | 1 | |
| health | u8 | 1 | |
| status_action | u8 | 1 | status (2 bits) + last action (3 bits) |
| memory | [u32; 2] | 8 | m0 scratch/accumulator, m1 lifetime messages received |
| goal | u32 | 4 | goal / task slot |
| task_result | u32 | 4 | last task result |
| counters | u16 | 2 | pending inbox count (high byte) + saturating outbox count (low byte) |
| inbox_head | u32 | 4 | head link into the message-node pool |
| **total** | | **26** | bot id is implicit (its index in the arrays) |

Queued messages add 16-byte nodes, held only while they sit in an inbox. In practice the
measured resident memory is about **47–48 bytes per live bot**, which covers the 26 bytes of
state, the message nodes in flight, the inter-shard buffers and allocator overhead.

## Benchmarks (measured on this machine)

Hardware: Intel(R) Xeon(R) Processor, 8 vCPUs (KVM), 16 GiB RAM, no swap, Linux x86_64.
Each row ran 30 ticks with 8 threads. RSS is the OS-reported `VmRSS`; peak is `VmHWM`.
Bytes/bot = (RSS − baseline RSS before spawn) / bots.

| bots | spawn s | RSS MiB | peak RSS MiB | bytes/bot (RSS) | bot ticks/s | delivered msgs | delivered msgs/s | dropped |
|---|---|---|---|---|---|---|---|---|
| 100,000 | 0.001 | 7.6 | 7.6 | 56.77 | 83.9 M | 1,287,071 | 36.0 M | 0 |
| 1,000,000 | 0.005 | 49.6 | 49.6 | 47.44 | 81.8 M | 12,865,702 | 35.1 M | 0 |
| 10,000,000 | 0.040 | 462.9 | 462.9 | 47.31 | 90.0 M | 128,722,488 | 38.6 M | 0 |
| **131,380,279** (max safe) | 0.442 | 6024.4 | 6024.4 | 47.67 | 54.3 M | 1,690,992,482 | 23.3 M | 0 |

The largest run held **131,380,279 live bots at once** in 6,024 MiB peak RSS. That is about
58% of the roughly 10.4 GiB of RAM available at the start, inside the 65% budget
(`--max-frac 0.65`). An earlier run on the same machine reached 127,516,350 bots
(5,869 MiB peak RSS, 47.85 B/bot). Raw output is in `bench-results/`.

Reproduce:

```sh
./target/release/max-bots bench --sizes 100k,1m,10m --ticks 30 --max-frac 0.65
```

## Quickstart

```sh
cargo build --release

# run a swarm for a fixed number of ticks, or for a wall-clock duration
./target/release/max-bots run --bots 1m --ticks 20
./target/release/max-bots run --bots 10000 --seconds 0.3 --topology ring --inspect 5

# scaling benchmark (adds the largest safe live count automatically)
./target/release/max-bots bench --sizes 100k,1m,10m --ticks 30

# show the per-bot layout
./target/release/max-bots layout

# HTTP server
./target/release/max-bots serve --bots 1m --port 8787 --paused
curl localhost:8787/health
curl localhost:8787/bots/42
curl -X POST localhost:8787/message -d '{"from":1,"to":42,"payload":777}'
curl -X POST localhost:8787/broadcast -d '{"topic":5,"payload":9}'
curl -X POST localhost:8787/run -d '{"ticks":3}'
curl -X POST localhost:8787/resume ; curl -X POST localhost:8787/pause
curl -X POST localhost:8787/scale -d '{"bots":2000000}'
curl -X POST localhost:8787/shutdown

cargo test --release
```

`--bots` accepts `k`/`m`/`g` suffixes. Other options: `--threads K`, `--roles mixed|scout|worker|router|coordinator|a,b,c,d`,
`--topics N`, `--relay`, `--coord-broadcast`.

### HTTP endpoints

| method | path | purpose |
|---|---|---|
| GET | `/` | list endpoints |
| GET | `/health` | liveness, bot count, running flag |
| GET | `/stats` | ticks, messages, memory |
| GET | `/bots/{id}` | inspect one bot (state, memory, inbox) |
| POST | `/message` | `{"from","to","payload","kind"}` direct message |
| POST | `/broadcast` | `{"topic","payload"}` topic broadcast (topic ≥ topics selects a role group) |
| POST | `/run` | `{"ticks":N}` |
| POST | `/pause`, `/resume` | stop or start continuous ticking |
| POST | `/scale` | `{"bots":N}` rebuild the swarm at a new size (refused if it would exceed safe RAM) |
| POST | `/shutdown` | stop the server |

## Online Coding Agent

The [`online-coding-agent/`](online-coding-agent/README.md) directory adds a zero-dependency
Python coding agent that runs on your own swarm. It reads live swarm state, signals a bot
cluster (for example `coder-0`) with stage messages, asks an LLM (xAI or OpenAI) to write
code and tests, runs the tests, and repairs failures. It works on `100k`, `1m`, `10m` or
`auto-max` swarms.

```sh
./target/release/max-bots serve --bots 100k --port 8787
export XAI_API_KEY=...
python3 online-coding-agent/agent.py "<coding task>" --cluster coder-0
```

See [online-coding-agent/README.md](online-coding-agent/README.md) for details.

## License

MIT

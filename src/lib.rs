//! max-bots: a maximum-density autonomous bot swarm engine.
//!
//! Every bot is an independently addressable, stateful entity stored in
//! cache-friendly Structure-of-Arrays columns: 20 bytes of state plus a 4-byte
//! inbox head link = 24 bytes per bot. Bots are partitioned into contiguous
//! shards, one shard per worker thread (pinned to its own core). Threads
//! exchange messages through per-(source, destination) double buffers and
//! advance in lock-step bulk-synchronous ticks separated by a barrier.
//! No locks and no allocations occur in the per-bot hot loop.

pub mod http;

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub const ROLE_SCOUT: u8 = 0;
pub const ROLE_WORKER: u8 = 1;
pub const ROLE_ROUTER: u8 = 2;
pub const ROLE_COORDINATOR: u8 = 3;
pub const ROLE_NAMES: [&str; 4] = ["scout", "worker", "router", "coordinator"];

pub const ST_ALIVE: u8 = 0;
pub const ST_BUSY: u8 = 1;
pub const ST_LOW_ENERGY: u8 = 2;
pub const ST_DEAD: u8 = 3;
pub const STATUS_NAMES: [&str; 4] = ["alive", "busy", "low_energy", "dead"];

pub const ACT_NONE: u8 = 0;
pub const ACT_IDLE: u8 = 1;
pub const ACT_SCOUT: u8 = 2;
pub const ACT_WORK: u8 = 3;
pub const ACT_FORWARD: u8 = 4;
pub const ACT_ASSIGN: u8 = 5;
pub const ACT_REPLY: u8 = 6;
pub const ACTION_NAMES: [&str; 7] =
    ["none", "idle", "scout", "work", "forward", "assign", "reply"];

pub const KIND_DATA: u8 = 0;
pub const KIND_TASK: u8 = 1;
pub const KIND_RESULT: u8 = 2;
pub const KIND_GOSSIP: u8 = 3;
pub const KIND_PING: u8 = 4;
pub const KIND_INJECT: u8 = 5;
pub const KIND_NAMES: [&str; 6] = ["data", "task", "result", "gossip", "ping", "inject"];

/// Maximum messages a bot's inbox holds; further arrivals are dropped and counted.
pub const INBOX_CAP: u32 = 255;
const NIL: u32 = 0;

/// Structural bytes of state stored per bot (excluding the inbox link and shared pools).
pub const STATE_BYTES_PER_BOT: usize = 20;
/// Structural bytes per bot including the 4-byte inbox head link.
pub const BYTES_PER_BOT_STRUCTURAL: usize = 26;

/// Communication topology used by autonomous decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topology {
    /// Neighbours are id-1 and id+1 on a ring.
    Ring,
    /// Ring neighbours plus occasional id xor 2^k long-range links (small world).
    SmallWorld,
    /// Every autonomous message goes to a pseudo-random bot.
    Random,
}

impl Topology {
    pub fn parse(s: &str) -> Option<Topology> {
        match s {
            "ring" => Some(Topology::Ring),
            "smallworld" | "small-world" | "sw" => Some(Topology::SmallWorld),
            "random" => Some(Topology::Random),
            _ => None,
        }
    }
    pub fn name(&self) -> &'static str {
        match self {
            Topology::Ring => "ring",
            Topology::SmallWorld => "smallworld",
            Topology::Random => "random",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub bots: u64,
    pub threads: usize,
    pub topics: u32,
    pub topology: Topology,
    /// Role mix weights: scout, worker, router, coordinator.
    pub role_mix: [u32; 4],
    /// Workers and routers relay received gossip to a neighbour (epidemic gossip).
    pub relay: bool,
    /// Autonomous coordinators assign tasks with topic broadcasts (each reaches N/topics bots).
    /// Off by default: coordinators then unicast the task to one subscriber of the chosen topic.
    pub coord_broadcast: bool,
}

impl Config {
    pub fn new(bots: u64) -> Config {
        Config {
            bots,
            threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
            topics: 64,
            topology: Topology::SmallWorld,
            role_mix: [1, 1, 1, 1],
            relay: false,
            coord_broadcast: false,
        }
    }
}

pub fn parse_roles(s: &str) -> Option<[u32; 4]> {
    match s {
        "mixed" | "all" => Some([1, 1, 1, 1]),
        "scout" | "scouts" => Some([1, 0, 0, 0]),
        "worker" | "workers" => Some([0, 1, 0, 0]),
        "router" | "routers" => Some([0, 0, 1, 0]),
        "coordinator" | "coordinators" => Some([0, 0, 0, 1]),
        _ => {
            let parts: Vec<u32> = s.split(',').filter_map(|p| p.trim().parse().ok()).collect();
            if parts.len() == 4 && parts.iter().sum::<u32>() > 0 {
                Some([parts[0], parts[1], parts[2], parts[3]])
            } else {
                None
            }
        }
    }
}

#[inline(always)]
pub fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

// ---------------------------------------------------------------------------
// Message nodes (16 bytes each) in per-shard pools with an intrusive free list.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Node {
    from: u32,
    payload: u32,
    next: u32,
    kind: u8,
    topic: u8, // topic + 1 if delivered by broadcast, 0 if direct
    _pad: u16,
}

struct Pool {
    nodes: Vec<Node>,
    free_head: u32,
    live: u64,
}

impl Pool {
    fn new() -> Pool {
        Pool { nodes: Vec::new(), free_head: NIL, live: 0 }
    }
    #[inline(always)]
    fn alloc(&mut self, n: Node) -> u32 {
        self.live += 1;
        if self.free_head != NIL {
            let idx = (self.free_head - 1) as usize;
            self.free_head = self.nodes[idx].next;
            self.nodes[idx] = n;
            idx as u32 + 1
        } else {
            self.nodes.push(n);
            self.nodes.len() as u32
        }
    }
    #[inline(always)]
    fn free(&mut self, h: u32) {
        let idx = (h - 1) as usize;
        self.nodes[idx].next = self.free_head;
        self.free_head = h;
        self.live -= 1;
    }
    fn bytes(&self) -> usize {
        self.nodes.capacity() * std::mem::size_of::<Node>()
    }
}

/// Direct message in flight between shards.
#[derive(Clone, Copy)]
#[repr(C)]
struct Msg {
    to: u32,
    from: u32,
    payload: u32,
    kind: u8,
    _pad: [u8; 3],
}

/// Topic broadcast in flight; expanded by each destination shard to its local subscribers.
#[derive(Clone, Copy)]
#[repr(C)]
struct Bcast {
    from: u32,
    payload: u32,
    topic: u16,
    kind: u8,
    _pad: u8,
}

enum ExtCmd {
    Direct { to: u32, from: u32, payload: u32, kind: u8 },
    Broadcast { topic: u16, from: u32, payload: u32, kind: u8 },
}

// ---------------------------------------------------------------------------
// Shard
// ---------------------------------------------------------------------------

pub struct Shard {
    pub start: u64,
    pub end: u64,
    // --- SoA state columns: 20 B/bot ---
    role: Vec<u8>,          // 1
    energy: Vec<u8>,        // 1
    health: Vec<u8>,        // 1
    status_action: Vec<u8>, // 1  status in low 2 bits, last action in bits 2..4
    mem: Vec<[u32; 2]>,     // 8  memory registers (m0 scratch/accumulator, m1 lifetime received)
    goal: Vec<u32>,         // 4  goal / task slot
    task_result: Vec<u32>,  // 4  last task result
    // --- inbox: 4 B/bot + counters packed in status? counters below ---
    inbox_head: Vec<u32>,   // 4  head of inbox linked list (node index + 1), NIL = empty
    counters: Vec<u16>,     // 2  pending inbox count (high byte), outbox count saturating (low byte)
    pool: Pool,
    out: [Vec<Vec<Msg>>; 2],
    bcast: [Vec<Vec<Bcast>>; 2],
    ext: Mutex<Vec<ExtCmd>>,
    pub ticks: u64,
    pub sent: u64,
    pub delivered: u64,
    pub processed: u64,
    pub dropped: u64,
    pub actions: u64,
    pub broadcasts: u64,
}

/// Snapshot of one bot, for inspection.
#[derive(Clone, Debug)]
pub struct BotView {
    pub id: u64,
    pub shard: usize,
    pub role: u8,
    pub status: u8,
    pub energy: u8,
    pub health: u8,
    pub last_action: u8,
    pub mem: [u32; 2],
    pub goal: u32,
    pub task_result: u32,
    pub inbox_pending: u32,
    pub outbox_count: u32,
    pub inbox: Vec<InboxMsg>,
    pub topics: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct InboxMsg {
    pub from: u32,
    pub payload: u32,
    pub kind: u8,
    pub broadcast_topic: Option<u8>,
}

/// Shard owning `id`, the inverse of the partition start(s) = s * n / k.
#[inline(always)]
fn shard_of_n(id: u64, n: u64, k: usize) -> usize {
    // ceil((id + 1) * k / n) - 1
    let mut s = (((id + 1) * k as u64).div_ceil(n) - 1) as usize;
    if s >= k {
        s = k - 1;
    }
    s
}

impl Shard {
    fn new(start: u64, end: u64, nshards: usize, cfg: &Config) -> Shard {
        let len = (end - start) as usize;
        let mk_out = || (0..nshards).map(|_| Vec::new()).collect::<Vec<Vec<Msg>>>();
        let mk_bc = || (0..nshards).map(|_| Vec::new()).collect::<Vec<Vec<Bcast>>>();
        let mut s = Shard {
            start,
            end,
            role: vec![0; len],
            energy: vec![0; len],
            health: vec![0; len],
            status_action: vec![0; len],
            mem: vec![[0; 2]; len],
            goal: vec![0; len],
            task_result: vec![0; len],
            inbox_head: vec![NIL; len],
            counters: vec![0; len],
            pool: Pool::new(),
            out: [mk_out(), mk_out()],
            bcast: [mk_bc(), mk_bc()],
            ext: Mutex::new(Vec::new()),
            ticks: 0,
            sent: 0,
            delivered: 0,
            processed: 0,
            dropped: 0,
            actions: 0,
            broadcasts: 0,
        };
        let total: u32 = cfg.role_mix.iter().sum::<u32>().max(1);
        for i in 0..len {
            let id = start + i as u64;
            let h = splitmix64(id ^ 0x5DEE_CE66_D1B4_F123);
            let mut pick = (h % total as u64) as u32;
            let mut role = 3u8;
            for (r, w) in cfg.role_mix.iter().enumerate() {
                if pick < *w {
                    role = r as u8;
                    break;
                }
                pick -= *w;
            }
            s.role[i] = role;
            s.energy[i] = 200 + ((h >> 8) & 55) as u8;
            s.health[i] = 255;
            s.status_action[i] = ST_ALIVE;
            s.mem[i] = [(h >> 16) as u32, 0];
            s.goal[i] = 0;
            s.task_result[i] = 0;
        }
        s
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        (self.end - self.start) as usize
    }

    fn topics_of(&self, id: u64, topics: u32) -> Vec<u32> {
        let i = (id - self.start) as usize;
        vec![(id % topics as u64) as u32, self.role[i] as u32 + topics]
    }

    /// Enqueue a message into a local bot's inbox (newest at head; drained fully each tick).
    #[inline(always)]
    fn enqueue(&mut self, l: usize, from: u32, payload: u32, kind: u8, topic: u8) {
        let pending = (self.counters[l] >> 8) as u32;
        if pending >= INBOX_CAP {
            // The message reached its destination but the inbox is full: count it as
            // delivered and dropped so delivered == processed + pending + dropped holds.
            self.delivered += 1;
            self.dropped += 1;
            return;
        }
        let next = self.inbox_head[l];
        let h = self.pool.alloc(Node { from, payload, next, kind, topic, _pad: 0 });
        self.inbox_head[l] = h;
        self.counters[l] = (((pending + 1) as u16) << 8) | (self.counters[l] & 0xFF);
        self.delivered += 1;
    }

    fn view(&self, id: u64, shard_idx: usize, topics: u32) -> BotView {
        let i = (id - self.start) as usize;
        let sa = self.status_action[i];
        let mut inbox = Vec::new();
        let mut h = self.inbox_head[i];
        while h != NIL {
            let n = self.pool.nodes[(h - 1) as usize];
            inbox.push(InboxMsg {
                from: n.from,
                payload: n.payload,
                kind: n.kind,
                broadcast_topic: if n.topic == 0 { None } else { Some(n.topic - 1) },
            });
            h = n.next;
        }
        inbox.reverse();
        // include externally injected messages not yet delivered (still queued for next tick)
        if let Ok(ext) = self.ext.lock() {
            for c in ext.iter() {
                if let ExtCmd::Direct { to, from, payload, kind } = c {
                    if *to as u64 == id {
                        inbox.push(InboxMsg { from: *from, payload: *payload, kind: *kind, broadcast_topic: None });
                    }
                }
            }
        }
        BotView {
            id,
            shard: shard_idx,
            role: self.role[i],
            status: sa & 3,
            energy: self.energy[i],
            health: self.health[i],
            last_action: (sa >> 2) & 7,
            mem: self.mem[i],
            goal: self.goal[i],
            task_result: self.task_result[i],
            inbox_pending: inbox.len() as u32,
            outbox_count: (self.counters[i] & 0xFF) as u32,
            inbox,
            topics: self.topics_of(id, topics),
        }
    }

    pub fn pool_bytes(&self) -> usize {
        self.pool.bytes()
    }
    fn buffer_bytes(&self) -> usize {
        let mut b = 0;
        for t in 0..2 {
            for v in &self.out[t] {
                b += v.capacity() * std::mem::size_of::<Msg>();
            }
            for v in &self.bcast[t] {
                b += v.capacity() * std::mem::size_of::<Bcast>();
            }
        }
        b
    }

    #[inline(always)]
    fn bump_out(&mut self, l: usize) {
        let c = self.counters[l];
        // Saturate at u8::MAX: saturating_add on the u16 would reach 256 and carry
        // into the high byte, inflating this bot's pending_inbox count by 1.
        let out = ((c & 0x00FF) as u8).saturating_add(1) as u16;
        self.counters[l] = (c & 0xFF00) | out;
    }

    #[inline(always)]
    fn send_direct(&mut self, ctx: &Ctx, l: usize, to: u64, payload: u32, kind: u8) {
        let to = to % ctx.n;
        let d = shard_of_n(to, ctx.n, ctx.nshards);
        self.out[ctx.cur][d].push(Msg {
            to: to as u32,
            from: (self.start + l as u64) as u32,
            payload,
            kind,
            _pad: [0; 3],
        });
        self.sent += 1;
        self.bump_out(l);
    }

    #[inline(always)]
    fn send_broadcast(&mut self, ctx: &Ctx, l: usize, topic: u32, payload: u32, kind: u8) {
        let b = Bcast { from: (self.start + l as u64) as u32, payload, topic: topic as u16, kind, _pad: 0 };
        for d in 0..ctx.nshards {
            self.bcast[ctx.cur][d].push(b);
        }
        self.sent += 1;
        self.broadcasts += 1;
        self.bump_out(l);
    }

    #[inline(always)]
    fn neighbour(&self, ctx: &Ctx, id: u64, r: u64) -> u64 {
        match ctx.topology {
            Topology::Ring => {
                if r & 1 == 0 {
                    (id + 1) % ctx.n
                } else {
                    (id + ctx.n - 1) % ctx.n
                }
            }
            Topology::SmallWorld => {
                if r & 3 != 0 {
                    if r & 1 == 0 {
                        (id + 1) % ctx.n
                    } else {
                        (id + ctx.n - 1) % ctx.n
                    }
                } else {
                    let bit = (r >> 8) % 32;
                    (id ^ (1u64 << bit)) % ctx.n
                }
            }
            Topology::Random => (r >> 16) % ctx.n,
        }
    }

    fn expand_broadcast(&mut self, ctx: &Ctx, topic: u32, from: u32, payload: u32, kind: u8) {
        let topics = ctx.topics;
        if topic < topics {
            let t = topic as u64;
            let tp = topics as u64;
            let mut id = self.start + ((t + tp - self.start % tp) % tp);
            while id < self.end {
                let l = (id - self.start) as usize;
                self.enqueue(l, from, payload, kind, (topic + 1) as u8);
                id += tp;
            }
        } else {
            let role = (topic - topics) as u8;
            for l in 0..self.len() {
                if self.role[l] == role {
                    self.enqueue(l, from, payload, kind, (topic.min(254) + 1) as u8);
                }
            }
        }
    }

    /// Deliver messages emitted by every shard (and external injectors) during the previous tick
    /// into the inboxes of this shard's bots.
    ///
    /// Safety: called only by the owner thread of `me`, and only when all threads are between
    /// ticks (barrier-separated), so no other thread mutates these buffers.
    unsafe fn deliver(&mut self, ctx: &Ctx, shards: &[ShardCell], me: usize) {
        // external commands
        let cmds: Vec<ExtCmd> = {
            let mut e = self.ext.lock().unwrap();
            if e.is_empty() {
                Vec::new()
            } else {
                e.drain(..).collect()
            }
        };
        for c in cmds {
            match c {
                ExtCmd::Direct { to, from, payload, kind } => {
                    let l = (to as u64 - self.start) as usize;
                    self.enqueue(l, from, payload, kind, 0);
                }
                ExtCmd::Broadcast { topic, from, payload, kind } => {
                    self.expand_broadcast(ctx, topic as u32, from, payload, kind);
                }
            }
        }
        let prev = ctx.cur ^ 1;
        for s in 0..ctx.nshards {
            let src: &mut Shard = if s == me { &mut *self } else { &mut *shards[s].0.get() };
            // Move the buffers out so we can mutate `self` while iterating.
            let msgs = std::mem::take(&mut src.out[prev][me]);
            let bs = std::mem::take(&mut src.bcast[prev][me]);
            for m in &msgs {
                let l = (m.to as u64 - self.start) as usize;
                self.enqueue(l, m.from, m.payload, m.kind, 0);
            }
            for b in &bs {
                self.expand_broadcast(ctx, b.topic as u32, b.from, b.payload, b.kind);
            }
            // return buffers (capacity retained) to the producer slot
            let src: &mut Shard = if s == me { &mut *self } else { &mut *shards[s].0.get() };
            let mut msgs = msgs;
            msgs.clear();
            src.out[prev][me] = msgs;
            let mut bs = bs;
            bs.clear();
            src.bcast[prev][me] = bs;
        }
    }

    /// One autonomous tick for every bot in this shard:
    /// read inbox -> update state & memory -> decide -> emit messages / execute task.
    fn run_bots(&mut self, ctx: &Ctx) {
        let len = self.len();
        let tick = ctx.tick;
        for i in 0..len {
            let id = self.start + i as u64;
            let role = self.role[i];
            let mut m0 = self.mem[i][0];
            let mut m1 = self.mem[i][1];
            let mut energy = self.energy[i];
            let health = self.health[i];
            let mut goal = self.goal[i];
            let mut result = self.task_result[i];
            let action;
            let mut inbox_msgs = 0u32;

            // 1. read inbox
            let mut h = self.inbox_head[i];
            let mut forward = 0u32;
            let mut do_forward = false;
            let mut reply_to: Option<u32> = None;
            while h != NIL {
                let node = self.pool.nodes[(h - 1) as usize];
                self.pool.free(h);
                h = node.next;
                inbox_msgs += 1;
                self.processed += 1;
                // 2. update state & memory
                m0 = m0.wrapping_add(node.payload) ^ node.from.rotate_left(7);
                m1 = m1.wrapping_add(1);
                match node.kind {
                    KIND_TASK => {
                        goal = node.payload | 1;
                    }
                    KIND_RESULT => {
                        result ^= node.payload;
                    }
                    KIND_GOSSIP => {
                        if role == ROLE_ROUTER || ctx.relay {
                            do_forward = true;
                            forward = node.payload ^ id as u32;
                        }
                    }
                    KIND_PING => {
                        reply_to = Some(node.from);
                    }
                    KIND_INJECT | KIND_DATA => {
                        if role == ROLE_ROUTER {
                            do_forward = true;
                            forward = node.payload;
                        }
                    }
                    _ => {}
                }
            }
            self.inbox_head[i] = NIL;
            self.counters[i] &= 0x00FF;

            // 3. decision + 4. emit / execute, by role
            let r = splitmix64(id.wrapping_mul(0x100_0000_01B3) ^ tick.wrapping_mul(0x9E37_79B9));
            if health == 0 {
                action = ACT_NONE;
            } else if energy < 8 {
                // rest and recharge
                energy = energy.saturating_add(48);
                action = ACT_IDLE;
            } else {
                match role {
                    ROLE_SCOUT => {
                        m0 ^= (r >> 32) as u32;
                        let to = self.neighbour(ctx, id, r);
                        self.send_direct(ctx, i, to, m0, KIND_GOSSIP);
                        energy -= 1;
                        action = ACT_SCOUT;
                    }
                    ROLE_WORKER => {
                        if goal != 0 {
                            result = splitmix64(goal as u64 ^ ((m0 as u64) << 32) ^ id) as u32;
                            let coord = id - (id % 4);
                            self.send_direct(ctx, i, coord, result, KIND_RESULT);
                            goal = 0;
                            energy = energy.saturating_sub(2);
                            action = ACT_WORK;
                        } else if do_forward {
                            let to = self.neighbour(ctx, id, r);
                            self.send_direct(ctx, i, to, forward, KIND_GOSSIP);
                            energy -= 1;
                            action = ACT_FORWARD;
                        } else {
                            energy = energy.saturating_add(1);
                            action = ACT_IDLE;
                        }
                    }
                    ROLE_ROUTER => {
                        if do_forward {
                            let to = self.neighbour(ctx, id, r >> 3);
                            self.send_direct(ctx, i, to, forward, KIND_GOSSIP);
                            energy -= 1;
                            action = ACT_FORWARD;
                        } else if let Some(p) = reply_to {
                            self.send_direct(ctx, i, p as u64, m0, KIND_DATA);
                            energy -= 1;
                            action = ACT_REPLY;
                        } else if inbox_msgs == 0 && (r & 7) == 0 {
                            let to = self.neighbour(ctx, id, r);
                            self.send_direct(ctx, i, to, m0, KIND_PING);
                            energy -= 1;
                            action = ACT_FORWARD;
                        } else {
                            energy = energy.saturating_add(1);
                            action = ACT_IDLE;
                        }
                    }
                    _ => {
                        if tick % 4 == (id % 4) {
                            let topic = (r % ctx.topics as u64) as u32;
                            let task = ((r >> 20) as u32) | 1;
                            if ctx.coord_broadcast {
                                self.send_broadcast(ctx, i, topic, task, KIND_TASK);
                            } else {
                                // unicast to one member of the chosen topic
                                let tp = ctx.topics as u64;
                                let members = (ctx.n - topic as u64).saturating_add(tp - 1) / tp;
                                let to = topic as u64 + tp * ((r >> 32) % members.max(1));
                                self.send_direct(ctx, i, to.min(ctx.n - 1), task, KIND_TASK);
                            }
                            energy = energy.saturating_sub(3);
                            action = ACT_ASSIGN;
                        } else if let Some(p) = reply_to {
                            self.send_direct(ctx, i, p as u64, result, KIND_DATA);
                            energy -= 1;
                            action = ACT_REPLY;
                        } else {
                            energy = energy.saturating_add(1);
                            action = ACT_IDLE;
                        }
                    }
                }
            }
            let _ = inbox_msgs;
            self.actions += 1;
            let status = if health == 0 {
                ST_DEAD
            } else if energy < 32 {
                ST_LOW_ENERGY
            } else if goal != 0 {
                ST_BUSY
            } else {
                ST_ALIVE
            };
            self.mem[i] = [m0, m1];
            self.energy[i] = energy;
            self.health[i] = health;
            self.goal[i] = goal;
            self.task_result[i] = result;
            self.status_action[i] = status | (action << 2);
        }
        self.ticks += 1;
    }
}

struct Ctx {
    tick: u64,
    n: u64,
    nshards: usize,
    topics: u32,
    topology: Topology,
    relay: bool,
    coord_broadcast: bool,
    cur: usize,
}

struct ShardCell(UnsafeCell<Shard>);
unsafe impl Sync for ShardCell {}
unsafe impl Send for ShardCell {}

// ---------------------------------------------------------------------------
// Shared control
// ---------------------------------------------------------------------------

pub struct Shared {
    shards: Vec<ShardCell>,
    pub cfg: Config,
    barrier: Barrier,
    run: AtomicBool,
    stop: AtomicBool,
    continuous: AtomicBool,
    target: AtomicU64,
    generation: AtomicU64,
    done_gen: Mutex<u64>,
    done_cv: Condvar,
    park_mu: Mutex<()>,
    park_cv: Condvar,
    finished: AtomicU64,
    /// Consensus flag: set by the barrier leader, read by all workers after the barrier,
    /// so every worker makes the same continue/stop decision at a tick boundary.
    go: AtomicBool,
    /// Readers (inspect/stats) take the read side; workers never hold it, but a writer
    /// (inspector) is excluded from workers by quiescing: see `Swarm::quiesce`.
    gate: RwLock<()>,
    /// Writer preference: number of inspectors/stats callers waiting for or holding the
    /// write side of `gate`. Workers do not re-take the read side while this is non-zero,
    /// so continuous ticking cannot starve inspectors.
    writers_waiting: AtomicUsize,
    writer_mu: Mutex<()>,
    writer_cv: Condvar,
    ext_pending: AtomicU64,
}

/// RAII guard for an external (writer) access to the swarm state.
struct WriteGate<'a> {
    shared: &'a Shared,
    _g: std::sync::RwLockWriteGuard<'a, ()>,
}

impl Drop for WriteGate<'_> {
    fn drop(&mut self) {
        let _m = self.shared.writer_mu.lock().unwrap();
        if self.shared.writers_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.writer_cv.notify_all();
        }
    }
}

impl Shared {
    /// Worker side: take the read side of the gate, yielding to waiting writers first.
    fn gate_read(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        if self.writers_waiting.load(Ordering::Acquire) != 0 {
            let mut m = self.writer_mu.lock().unwrap();
            while self.writers_waiting.load(Ordering::Acquire) != 0 {
                m = self.writer_cv.wait(m).unwrap();
            }
        }
        self.gate.read().unwrap()
    }
    /// External side: announce intent (so workers yield), then take the write side.
    fn gate_write(&self) -> WriteGate<'_> {
        self.writers_waiting.fetch_add(1, Ordering::AcqRel);
        match self.gate.write() {
            Ok(g) => WriteGate { shared: self, _g: g },
            Err(_) => {
                self.writers_waiting.fetch_sub(1, Ordering::AcqRel);
                panic!("swarm gate poisoned")
            }
        }
    }
    fn nshards(&self) -> usize {
        self.shards.len()
    }
    #[inline]
    pub fn shard_of(&self, id: u64) -> usize {
        shard_of_n(id, self.cfg.bots, self.nshards())
    }
    #[inline]
    unsafe fn shard(&self, i: usize) -> &Shard {
        &*self.shards[i].0.get()
    }
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn shard_mut(&self, i: usize) -> &mut Shard {
        &mut *self.shards[i].0.get()
    }
}

fn make_ctx(shared: &Shared, tick: u64, k: usize) -> Ctx {
    Ctx {
        tick,
        n: shared.cfg.bots,
        nshards: k,
        topics: shared.cfg.topics,
        topology: shared.cfg.topology,
        relay: shared.cfg.relay,
        coord_broadcast: shared.cfg.coord_broadcast,
        cur: (tick & 1) as usize,
    }
}

fn worker(shared: Arc<Shared>, idx: usize) {
    let k = shared.nshards();
    let mut seen_gen = 0u64;
    loop {
        {
            let mut g = shared.park_mu.lock().unwrap();
            while shared.generation.load(Ordering::Acquire) == seen_gen
                && !shared.stop.load(Ordering::Acquire)
            {
                g = shared.park_cv.wait(g).unwrap();
            }
        }
        if shared.stop.load(Ordering::Acquire) {
            return;
        }
        seen_gen = shared.generation.load(Ordering::Acquire);
        // Lock-step ticks. The continue/stop decision is made once per tick boundary by the
        // barrier leader and observed by every worker after the barrier, so workers can never
        // disagree about leaving the loop (which would strand others on a barrier).
        loop {
            let leader = shared.barrier.wait().is_leader();
            if leader {
                let tick = unsafe { shared.shard(0).ticks };
                let go = !shared.stop.load(Ordering::Acquire)
                    && shared.run.load(Ordering::Acquire)
                    && (shared.continuous.load(Ordering::Acquire)
                        || tick < shared.target.load(Ordering::Acquire));
                shared.go.store(go, Ordering::Release);
            }
            shared.barrier.wait();
            if !shared.go.load(Ordering::Acquire) {
                break;
            }
            let tick = unsafe { shared.shard(idx).ticks };
            let ctx = make_ctx(&shared, tick, k);
            // The gate keeps inspectors out while any worker is inside a tick. It is released
            // BEFORE the barrier: holding it across the barrier could deadlock with an
            // inspector queued for the write side (writer-preferring RwLock blocks new readers).
            {
                let _gate = shared.gate_read();
                unsafe {
                    let me = shared.shard_mut(idx);
                    me.deliver(&ctx, &shared.shards, idx);
                    me.run_bots(&ctx);
                }
            }
            shared.barrier.wait();
        }
        if shared.stop.load(Ordering::Acquire) {
            return;
        }
        // Final delivery pass so messages emitted in the last tick land in target inboxes.
        {
            let tick = unsafe { shared.shard(idx).ticks };
            let ctx = make_ctx(&shared, tick, k);
            let _gate = shared.gate_read();
            unsafe {
                let me = shared.shard_mut(idx);
                me.deliver(&ctx, &shared.shards, idx);
            }
        }
        shared.barrier.wait();
        let f = shared.finished.fetch_add(1, Ordering::AcqRel) + 1;
        if f as usize == k {
            let mut d = shared.done_gen.lock().unwrap();
            *d = seen_gen;
            shared.done_cv.notify_all();
        }
    }
}

// ---------------------------------------------------------------------------
// Swarm handle
// ---------------------------------------------------------------------------

pub struct Swarm {
    pub shared: Arc<Shared>,
    handles: Vec<JoinHandle<()>>,
    running: bool,
    spawn_time: Duration,
    baseline_rss: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub bots: u64,
    pub threads: usize,
    pub ticks: u64,
    pub bot_ticks: u64,
    pub sent: u64,
    pub delivered: u64,
    pub processed: u64,
    pub dropped: u64,
    pub actions: u64,
    pub broadcasts: u64,
    pub pending_inbox: u64,
    pub pool_nodes_live: u64,
    pub state_bytes: u64,
    pub pool_bytes: u64,
    pub buffer_bytes: u64,
    pub rss_bytes: u64,
    pub hwm_bytes: u64,
    pub running: bool,
}

impl Stats {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"bots\":{},\"threads\":{},\"ticks\":{},\"bot_ticks\":{},\"messages_sent\":{},\"messages_delivered\":{},\"messages_processed\":{},\"messages_dropped\":{},\"actions\":{},\"broadcasts\":{},\"pending_inbox\":{},\"queued_nodes_live\":{},\"state_bytes\":{},\"pool_bytes\":{},\"buffer_bytes\":{},\"rss_bytes\":{},\"peak_rss_bytes\":{},\"running\":{}}}",
            self.bots, self.threads, self.ticks, self.bot_ticks, self.sent, self.delivered, self.processed,
            self.dropped, self.actions, self.broadcasts, self.pending_inbox, self.pool_nodes_live,
            self.state_bytes, self.pool_bytes, self.buffer_bytes, self.rss_bytes, self.hwm_bytes, self.running
        )
    }
}

impl BotView {
    pub fn to_json(&self) -> String {
        let inbox: Vec<String> = self
            .inbox
            .iter()
            .map(|m| {
                format!(
                    "{{\"from\":{},\"payload\":{},\"kind\":\"{}\",\"broadcast_topic\":{}}}",
                    m.from,
                    m.payload,
                    KIND_NAMES.get(m.kind as usize).unwrap_or(&"unknown"),
                    m.broadcast_topic.map(|t| t.to_string()).unwrap_or("null".into())
                )
            })
            .collect();
        format!(
            "{{\"id\":{},\"shard\":{},\"role\":\"{}\",\"status\":\"{}\",\"energy\":{},\"health\":{},\"last_action\":\"{}\",\"memory\":[{},{}],\"goal\":{},\"task_result\":{},\"inbox_pending\":{},\"outbox_count\":{},\"topics\":[{}],\"inbox\":[{}]}}",
            self.id,
            self.shard,
            ROLE_NAMES[self.role as usize & 3],
            STATUS_NAMES[self.status as usize & 3],
            self.energy,
            self.health,
            ACTION_NAMES.get(self.last_action as usize).unwrap_or(&"unknown"),
            self.mem[0],
            self.mem[1],
            self.goal,
            self.task_result,
            self.inbox_pending,
            self.outbox_count,
            self.topics.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(","),
            inbox.join(",")
        )
    }
}

#[cfg(not(any(target_os = "windows", target_os = "macos")))]
fn proc_status_kb(field: &str) -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for line in s.lines() {
            if let Some(rest) = line.strip_prefix(field) {
                return rest.trim().trim_end_matches("kB").trim().parse::<u64>().unwrap_or(0);
            }
        }
    }
    0
}

/// Windows memory reporting through kernel32 (zero dependencies).
#[cfg(target_os = "windows")]
mod win_mem {
    use std::ffi::c_void;

    #[repr(C)]
    #[derive(Default)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[repr(C)]
    #[derive(Default)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
        fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
    }

    /// (working set, peak working set) in bytes, the Windows equivalent of VmRSS / VmHWM.
    pub fn process_memory() -> (u64, u64) {
        let mut c = ProcessMemoryCounters::default();
        c.cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
        let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) };
        if ok == 0 {
            (0, 0)
        } else {
            (c.working_set_size as u64, c.peak_working_set_size as u64)
        }
    }

    pub fn avail_phys() -> u64 {
        let mut m = MemoryStatusEx::default();
        m.length = std::mem::size_of::<MemoryStatusEx>() as u32;
        if unsafe { GlobalMemoryStatusEx(&mut m) } == 0 {
            0
        } else {
            m.avail_phys
        }
    }
}

/// macOS memory reporting through libSystem / Mach (zero dependencies).
#[cfg(target_os = "macos")]
mod mac_mem {
    use std::ffi::c_void;

    type KernReturn = i32;
    type MachPort = u32;
    type MsgNumber = u32;

    const KERN_SUCCESS: KernReturn = 0;
    const MACH_TASK_BASIC_INFO: u32 = 20;
    const HOST_VM_INFO64: i32 = 4;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct TimeValue {
        seconds: i32,
        microseconds: i32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct MachTaskBasicInfo {
        virtual_size: u64,
        resident_size: u64,
        resident_size_max: u64,
        user_time: TimeValue,
        system_time: TimeValue,
        policy: i32,
        suspend_count: i32,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct Timeval {
        tv_sec: i64,
        tv_usec: i32,
        _pad: i32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct Rusage {
        ru_utime: Timeval,
        ru_stime: Timeval,
        ru_maxrss: i64,
        ru_ixrss: i64,
        ru_idrss: i64,
        ru_isrss: i64,
        ru_minflt: i64,
        ru_majflt: i64,
        ru_nswap: i64,
        ru_inblock: i64,
        ru_oublock: i64,
        ru_msgsnd: i64,
        ru_msgrcv: i64,
        ru_nsignals: i64,
        ru_nvcsw: i64,
        ru_nivcsw: i64,
    }

    #[repr(C)]
    #[derive(Default)]
    struct VmStatistics64 {
        free_count: u32,
        active_count: u32,
        inactive_count: u32,
        wire_count: u32,
        zero_fill_count: u64,
        reactivations: u64,
        pageins: u64,
        pageouts: u64,
        faults: u64,
        cow_faults: u64,
        lookups: u64,
        hits: u64,
        purges: u64,
        purgeable_count: u32,
        speculative_count: u32,
        decompressions: u64,
        compressions: u64,
        swapins: u64,
        swapouts: u64,
        compressor_page_count: u32,
        throttled_count: u32,
        external_page_count: u32,
        internal_page_count: u32,
        total_uncompressed_pages_in_compressor: u64,
    }

    extern "C" {
        static mach_task_self_: MachPort;
        fn task_info(
            target_task: MachPort,
            flavor: u32,
            task_info_out: *mut c_void,
            task_info_out_cnt: *mut MsgNumber,
        ) -> KernReturn;
        fn mach_host_self() -> MachPort;
        fn host_statistics64(
            host: MachPort,
            flavor: i32,
            host_info_out: *mut c_void,
            host_info_out_cnt: *mut MsgNumber,
        ) -> KernReturn;
        fn host_page_size(host: MachPort, out_page_size: *mut usize) -> KernReturn;
        fn getrusage(who: i32, usage: *mut Rusage) -> i32;
    }

    fn count_of<T>() -> MsgNumber {
        (std::mem::size_of::<T>() / std::mem::size_of::<u32>()) as MsgNumber
    }

    fn task_basic_info() -> Option<MachTaskBasicInfo> {
        let mut info = MachTaskBasicInfo::default();
        let mut count = count_of::<MachTaskBasicInfo>();
        let kr = unsafe {
            task_info(
                mach_task_self_,
                MACH_TASK_BASIC_INFO,
                &mut info as *mut _ as *mut c_void,
                &mut count,
            )
        };
        if kr == KERN_SUCCESS {
            Some(info)
        } else {
            None
        }
    }

    /// Current resident set size in bytes (VmRSS equivalent).
    pub fn rss() -> u64 {
        task_basic_info().map(|i| i.resident_size).unwrap_or(0)
    }

    /// Peak resident set size in bytes (VmHWM equivalent).
    /// `ru_maxrss` is already in bytes on macOS; also consider the Mach peak.
    pub fn peak_rss() -> u64 {
        let mut ru = Rusage::default();
        let maxrss = if unsafe { getrusage(0, &mut ru) } == 0 && ru.ru_maxrss > 0 {
            ru.ru_maxrss as u64
        } else {
            0
        };
        let (cur, mach_peak) = task_basic_info()
            .map(|i| (i.resident_size, i.resident_size_max))
            .unwrap_or((0, 0));
        cur.max(maxrss).max(mach_peak)
    }

    /// Memory the OS can hand out without swapping: free + inactive + speculative pages.
    pub fn avail() -> u64 {
        let host = unsafe { mach_host_self() };
        let mut vm = VmStatistics64::default();
        let mut count = count_of::<VmStatistics64>();
        let kr = unsafe {
            host_statistics64(host, HOST_VM_INFO64, &mut vm as *mut _ as *mut c_void, &mut count)
        };
        if kr != KERN_SUCCESS {
            return 0;
        }
        let mut page: usize = 0;
        let page_size = if unsafe { host_page_size(host, &mut page) } == KERN_SUCCESS && page > 0 {
            page as u64
        } else {
            16384 // Apple Silicon default page size
        };
        let pages = vm.free_count as u64 + vm.inactive_count as u64 + vm.speculative_count as u64;
        pages * page_size
    }
}

pub fn rss_bytes() -> u64 {
    #[cfg(target_os = "windows")]
    {
        win_mem::process_memory().0
    }
    #[cfg(target_os = "macos")]
    {
        mac_mem::rss()
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        proc_status_kb("VmRSS:") * 1024
    }
}
pub fn hwm_bytes() -> u64 {
    #[cfg(target_os = "windows")]
    {
        win_mem::process_memory().1
    }
    #[cfg(target_os = "macos")]
    {
        mac_mem::peak_rss()
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        proc_status_kb("VmHWM:") * 1024
    }
}
pub fn mem_available_bytes() -> u64 {
    #[cfg(target_os = "windows")]
    {
        win_mem::avail_phys()
    }
    #[cfg(target_os = "macos")]
    {
        mac_mem::avail()
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
            for line in s.lines() {
                if let Some(rest) = line.strip_prefix("MemAvailable:") {
                    return rest
                        .trim()
                        .trim_end_matches("kB")
                        .trim()
                        .parse::<u64>()
                        .unwrap_or(0)
                        * 1024;
                }
            }
        }
        0
    }
}

fn pin_to_cpu(i: usize) {
    #[cfg(target_os = "linux")]
    unsafe {
        let ncpu = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
        let cpu = i % ncpu;
        let mut set = [0u64; 16];
        set[cpu / 64] |= 1u64 << (cpu % 64);
        extern "C" {
            fn sched_setaffinity(pid: i32, cpusetsize: usize, mask: *const u8) -> i32;
        }
        sched_setaffinity(0, 128, set.as_ptr() as *const u8);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = i;
}

impl Swarm {
    pub fn spawn(cfg: Config) -> Result<Swarm, String> {
        if cfg.bots == 0 {
            return Err("bots must be > 0".into());
        }
        if cfg.bots > u32::MAX as u64 {
            return Err("bots must be <= 2^32-1 (32-bit bot ids)".into());
        }
        let baseline_rss = rss_bytes();
        let t0 = Instant::now();
        let mut cfg = cfg;
        cfg.threads = cfg.threads.max(1).min(cfg.bots as usize);
        if cfg.topics == 0 {
            cfg.topics = 1;
        }
        if cfg.topics > 4096 {
            return Err("topics must be <= 4096".into());
        }
        let threads = cfg.threads;
        let n = cfg.bots;
        let built: Vec<Shard> = std::thread::scope(|sc| {
            let mut hs = Vec::new();
            for s in 0..threads {
                let c = cfg;
                let a = s as u64 * n / threads as u64;
                let b = (s as u64 + 1) * n / threads as u64;
                hs.push(sc.spawn(move || Shard::new(a, b, threads, &c)));
            }
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let shards = built.into_iter().map(|s| ShardCell(UnsafeCell::new(s))).collect();
        let shared = Arc::new(Shared {
            shards,
            cfg,
            barrier: Barrier::new(threads),
            run: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            continuous: AtomicBool::new(false),
            target: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            done_gen: Mutex::new(0),
            done_cv: Condvar::new(),
            park_mu: Mutex::new(()),
            park_cv: Condvar::new(),
            finished: AtomicU64::new(0),
            go: AtomicBool::new(false),
            gate: RwLock::new(()),
            writers_waiting: AtomicUsize::new(0),
            writer_mu: Mutex::new(()),
            writer_cv: Condvar::new(),
            ext_pending: AtomicU64::new(0),
        });
        let mut handles = Vec::new();
        for s in 0..threads {
            let sh = shared.clone();
            handles.push(
                std::thread::Builder::new()
                    .name(format!("swarm-{}", s))
                    .spawn(move || {
                        pin_to_cpu(s);
                        worker(sh, s)
                    })
                    .map_err(|e| e.to_string())?,
            );
        }
        let spawn_time = t0.elapsed();
        Ok(Swarm { shared, handles, running: false, spawn_time, baseline_rss })
    }

    pub fn spawn_time(&self) -> Duration {
        self.spawn_time
    }
    pub fn baseline_rss(&self) -> u64 {
        self.baseline_rss
    }
    pub fn bots(&self) -> u64 {
        self.shared.cfg.bots
    }
    pub fn threads(&self) -> usize {
        self.shared.nshards()
    }
    pub fn config(&self) -> &Config {
        &self.shared.cfg
    }

    fn launch(&mut self, continuous: bool, target: u64) {
        self.shared.continuous.store(continuous, Ordering::Release);
        self.shared.target.store(target, Ordering::Release);
        self.shared.finished.store(0, Ordering::Release);
        self.shared.run.store(true, Ordering::Release);
        let _g = self.shared.park_mu.lock().unwrap();
        self.shared.generation.fetch_add(1, Ordering::AcqRel);
        self.shared.park_cv.notify_all();
        self.running = true;
    }

    fn wait_done(&mut self) {
        let want = self.shared.generation.load(Ordering::Acquire);
        let mut d = self.shared.done_gen.lock().unwrap();
        while *d < want {
            d = self.shared.done_cv.wait(d).unwrap();
        }
        self.running = false;
    }

    /// Run exactly `ticks` swarm ticks (blocking).
    pub fn run_ticks(&mut self, ticks: u64) {
        if ticks == 0 {
            return;
        }
        // serialized by let _op = self.op.lock().unwrap();mut self or the server mutex
        if self.running {
            return;
        }
        let cur = self.ticks_done_raw();
        self.launch(false, cur + ticks);
        self.wait_done();
    }

    /// Run continuously for a wall-clock duration (blocking). Returns ticks executed.
    pub fn run_for(&mut self, dur: Duration) -> u64 {
        let before = self.ticks_done_raw();
        self.start_continuous();
        std::thread::sleep(dur);
        self.pause();
        self.ticks_done_raw() - before
    }

    pub fn start_continuous(&mut self) {
        // serialized by let _op = self.op.lock().unwrap();mut self or the server mutex
        if self.running {
            return;
        }
        self.launch(true, u64::MAX);
    }

    pub fn pause(&mut self) {
        // serialized by let _op = self.op.lock().unwrap();mut self or the server mutex
        if !self.running {
            return;
        }
        self.shared.run.store(false, Ordering::Release);
        self.wait_done();
    }

    pub fn is_running(&self) -> bool {
        self.running
    }

    fn ticks_done_raw(&self) -> u64 {
        unsafe { self.shared.shard(0).ticks }
    }

    pub fn ticks_done(&self) -> u64 {
        let _g = self.shared.gate_write();
        self.ticks_done_raw()
    }

    /// Queue a direct message. Delivered to the target inbox at the start of the next tick
    /// (immediately visible in inspection as pending).
    pub fn send(&self, from: u64, to: u64, payload: u32, kind: u8) -> Result<(), String> {
        if to >= self.bots() {
            return Err(format!("unknown bot id {}", to));
        }
        let s = self.shared.shard_of(to);
        unsafe { self.shared.shard(s) }
            .ext
            .lock()
            .unwrap()
            .push(ExtCmd::Direct { to: to as u32, from: from as u32, payload, kind });
        self.shared.ext_pending.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Queue a topic broadcast (topic < topics) or role-group broadcast (topic = topics + role).
    pub fn broadcast(&self, from: u64, topic: u32, payload: u32, kind: u8) -> Result<(), String> {
        let t = self.shared.cfg.topics;
        if topic >= t + 4 {
            return Err(format!(
                "unknown topic {} (topics 0..{}, role groups {}..{})",
                topic, t, t, t + 4
            ));
        }
        for s in 0..self.shared.nshards() {
            unsafe { self.shared.shard(s) }
                .ext
                .lock()
                .unwrap()
                .push(ExtCmd::Broadcast { topic: topic as u16, from: from as u32, payload, kind });
        }
        self.shared.ext_pending.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// When paused, deliver queued external messages into inboxes without advancing bot logic.
    pub fn flush_external(&self) {
        if self.running || self.shared.ext_pending.load(Ordering::Relaxed) == 0 {
            return;
        }
        let _g = self.shared.gate_write();
        for s in 0..self.shared.nshards() {
            let sh = unsafe { self.shared.shard_mut(s) };
            let cmds: Vec<ExtCmd> = sh.ext.lock().unwrap().drain(..).collect();
            let tick = sh.ticks;
            let ctx = Ctx {
                tick,
                n: self.shared.cfg.bots,
                nshards: self.shared.nshards(),
                topics: self.shared.cfg.topics,
                topology: self.shared.cfg.topology,
                relay: self.shared.cfg.relay,
                coord_broadcast: self.shared.cfg.coord_broadcast,
                cur: (tick & 1) as usize,
            };
            for c in cmds {
                match c {
                    ExtCmd::Direct { to, from, payload, kind } => {
                        let l = (to as u64 - sh.start) as usize;
                        sh.enqueue(l, from, payload, kind, 0);
                    }
                    ExtCmd::Broadcast { topic, from, payload, kind } => {
                        sh.expand_broadcast(&ctx, topic as u32, from, payload, kind);
                    }
                }
            }
        }
        self.shared.ext_pending.store(0, Ordering::Relaxed);
    }

    pub fn inspect(&self, id: u64) -> Option<BotView> {
        if id >= self.bots() {
            return None;
        }
        self.flush_external();
        let _g = self.shared.gate_write();
        let s = self.shared.shard_of(id);
        Some(unsafe { self.shared.shard(s) }.view(id, s, self.shared.cfg.topics))
    }

    pub fn stats(&self) -> Stats {
        let _g = self.shared.gate_write();
        let mut st = Stats { bots: self.bots(), threads: self.threads(), running: self.running, ..Default::default() };
        let mut min_ticks = u64::MAX;
        for s in 0..self.shared.nshards() {
            let sh = unsafe { self.shared.shard(s) };
            min_ticks = min_ticks.min(sh.ticks);
            st.sent += sh.sent;
            st.delivered += sh.delivered;
            st.processed += sh.processed;
            st.dropped += sh.dropped;
            st.actions += sh.actions;
            st.broadcasts += sh.broadcasts;
            st.state_bytes += (sh.len() * BYTES_PER_BOT_STRUCTURAL) as u64;
            st.pool_bytes += sh.pool_bytes() as u64;
            st.buffer_bytes += sh.buffer_bytes() as u64;
            st.pool_nodes_live += sh.pool.live;
            for c in &sh.counters {
                st.pending_inbox += (c >> 8) as u64;
            }
            for e in sh.ext.lock().unwrap().iter() {
                if let ExtCmd::Direct { .. } = e {
                    st.pending_inbox += 1;
                }
            }
        }
        st.ticks = min_ticks;
        st.bot_ticks = min_ticks * self.bots();
        st.rss_bytes = rss_bytes();
        st.hwm_bytes = hwm_bytes();
        st
    }

    /// Checksum over all bot state, for integrity checks.
    pub fn state_checksum(&self) -> u64 {
        let _g = self.shared.gate_write();
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for s in 0..self.shared.nshards() {
            let sh = unsafe { self.shared.shard(s) };
            for i in 0..sh.len() {
                let gid = sh.start + i as u64;
                let vals = [
                    sh.role[i] as u64,
                    sh.energy[i] as u64,
                    sh.health[i] as u64,
                    sh.status_action[i] as u64,
                    sh.mem[i][0] as u64,
                    sh.mem[i][1] as u64,
                    sh.goal[i] as u64,
                    sh.task_result[i] as u64,
                    sh.counters[i] as u64,
                ];
                for v in vals {
                    h ^= v.wrapping_add(gid);
                    h = h.wrapping_mul(0x100_0000_01B3);
                }
            }
        }
        h
    }

    /// Copy of one bot's lifetime received-message counter (memory register 1).
    pub fn received_count(&self, id: u64) -> Option<u32> {
        self.inspect(id).map(|v| v.mem[1])
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        self.pause();
        self.shared.stop.store(true, Ordering::Release);
        {
            let _g = self.shared.park_mu.lock().unwrap();
            self.shared.park_cv.notify_all();
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Minimal JSON helpers (no external dependencies)
// ---------------------------------------------------------------------------

pub fn json_escape(s: &str) -> String {
    let mut o = String::new();
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

/// Extract an unsigned integer field from a flat JSON object, or from query/form encoding.
pub fn json_u64(body: &str, key: &str) -> Option<u64> {
    let pat = format!("\"{}\"", key);
    let mut pos = 0;
    while let Some(p) = body[pos..].find(&pat) {
        let after = pos + p + pat.len();
        let rest = body[after..].trim_start();
        if let Some(r) = rest.strip_prefix(':') {
            let r = r.trim_start().trim_start_matches('"');
            let digits: String = r.chars().take_while(|c| c.is_ascii_digit()).collect();
            return if digits.is_empty() { None } else { digits.parse().ok() };
        }
        pos = after;
    }
    // form / query style key=value
    for part in body.split(['&', '?']) {
        if let Some(v) = part.trim().strip_prefix(&format!("{}=", key)) {
            return v.trim().parse().ok();
        }
    }
    None
}

pub fn json_str<'a>(body: &'a str, key: &str) -> Option<&'a str> {
    let pat = format!("\"{}\"", key);
    if let Some(p) = body.find(&pat) {
        let rest = body[p + pat.len()..].trim_start().strip_prefix(':')?.trim_start();
        let rest = rest.strip_prefix('"')?;
        let end = rest.find('"')?;
        return Some(&rest[..end]);
    }
    for part in body.split(['&', '?']) {
        if let Some(v) = part.trim().strip_prefix(&format!("{}=", key)) {
            return Some(v.trim());
        }
    }
    None
}

pub fn kind_from_str(s: &str) -> Option<u8> {
    KIND_NAMES.iter().position(|k| *k == s).map(|p| p as u8)
}

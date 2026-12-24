use max_bots::*;
use std::time::Duration;

fn cfg(n: u64, threads: usize) -> Config {
    let mut c = Config::new(n);
    c.threads = threads;
    c
}

/// Config where bots never send autonomous messages, so injected traffic is isolated.
fn quiet(n: u64, threads: usize) -> Config {
    let mut c = cfg(n, threads);
    c.role_mix = [0, 1, 0, 0]; // workers: idle unless given a task or message
    c
}

#[test]
fn spawn_creates_addressable_bots_with_roles() {
    let sw = Swarm::spawn(cfg(1000, 4)).unwrap();
    let mut roles = [0; 4];
    for id in 0..1000 {
        let v = sw.inspect(id).expect("bot exists");
        assert_eq!(v.id, id);
        assert_eq!(v.health, 255);
        assert!(v.energy >= 200);
        roles[v.role as usize] += 1;
        assert_eq!(v.mem[1], 0);
    }
    assert!(roles.iter().all(|&r| r > 0), "all four roles present: {:?}", roles);
    assert!(sw.inspect(1000).is_none());
}

#[test]
fn state_persists_and_evolves_across_ticks() {
    let mut sw = Swarm::spawn(cfg(5000, 4)).unwrap();
    let before: Vec<_> = (0..5000).map(|i| sw.inspect(i).unwrap()).collect();
    sw.run_ticks(3);
    let mid: Vec<_> = (0..5000).map(|i| sw.inspect(i).unwrap()).collect();
    sw.run_ticks(3);
    let after: Vec<_> = (0..5000).map(|i| sw.inspect(i).unwrap()).collect();
    let mut changed = 0;
    for i in 0..5000 {
        // role is identity: never changes
        assert_eq!(before[i].role, mid[i].role);
        assert_eq!(mid[i].role, after[i].role);
        if before[i].mem != after[i].mem || before[i].energy != after[i].energy {
            changed += 1;
        }
    }
    assert!(changed > 4000, "state should evolve: {}", changed);
    assert_eq!(sw.ticks_done(), 6);
    // persistence: inspecting twice without ticking returns identical state
    let a = sw.inspect(42).unwrap();
    let b = sw.inspect(42).unwrap();
    assert_eq!(a.mem, b.mem);
    assert_eq!(a.energy, b.energy);
    assert_eq!(a.task_result, b.task_result);
}

#[test]
fn bots_are_isolated_from_each_other() {
    // Quiet workers: a message to bot 10 must not alter any other bot.
    let mut sw = Swarm::spawn(quiet(2000, 3)).unwrap();
    sw.run_ticks(2);
    let snapshot: Vec<_> = (0..2000).map(|i| sw.inspect(i).unwrap()).collect();
    sw.send(0, 10, 777, KIND_DATA).unwrap();
    sw.run_ticks(1);
    for i in 0..2000 {
        let v = sw.inspect(i).unwrap();
        if i == 10 {
            assert_eq!(v.mem[1], snapshot[i as usize].mem[1] + 1, "target processed the message");
        } else {
            assert_eq!(v.mem, snapshot[i as usize].mem, "bot {} changed without receiving anything", i);
        }
    }
}

#[test]
fn direct_message_between_specific_ids_is_delivered_and_processed() {
    for threads in [1usize, 2, 4, 8] {
        let mut sw = Swarm::spawn(quiet(10_000, threads)).unwrap();
        // crosses shard boundaries
        sw.send(3, 9999, 123456, KIND_DATA).unwrap();
        sw.send(9999, 3, 654321, KIND_PING).unwrap();
        // pending before any tick
        let v = sw.inspect(9999).unwrap();
        assert_eq!(v.inbox_pending, 1);
        assert_eq!(v.inbox[0].from, 3);
        assert_eq!(v.inbox[0].payload, 123456);
        sw.run_ticks(1);
        let a = sw.inspect(9999).unwrap();
        let b = sw.inspect(3).unwrap();
        assert_eq!(a.mem[1], 1, "threads={}", threads);
        assert_eq!(b.mem[1], 1, "threads={}", threads);
        assert_eq!(a.inbox_pending, 0);
        let st = sw.stats();
        assert_eq!(st.processed, 2);
        assert!(st.delivered >= 2);
    }
}

#[test]
fn multiple_messages_queue_in_fifo_inbox() {
    let mut sw = Swarm::spawn(quiet(100, 2)).unwrap();
    for p in 1..=5u32 {
        sw.send(1, 50, p, KIND_DATA).unwrap();
    }
    let v = sw.inspect(50).unwrap();
    assert_eq!(v.inbox_pending, 5);
    let payloads: Vec<u32> = v.inbox.iter().map(|m| m.payload).collect();
    assert_eq!(payloads, vec![1, 2, 3, 4, 5]);
    sw.run_ticks(1);
    assert_eq!(sw.inspect(50).unwrap().mem[1], 5);
}

#[test]
fn topic_broadcast_reaches_exactly_the_topic_subscribers() {
    let mut sw = Swarm::spawn(quiet(6400, 4)).unwrap();
    let topics = sw.config().topics as u64;
    sw.broadcast(0, 7, 99, KIND_DATA).unwrap();
    sw.run_ticks(1);
    let mut got = 0;
    for id in 0..6400 {
        let r = sw.inspect(id).unwrap().mem[1];
        if id % topics == 7 {
            assert_eq!(r, 1, "subscriber {} missed broadcast", id);
            got += 1;
        } else {
            assert_eq!(r, 0, "non-subscriber {} received broadcast", id);
        }
    }
    assert_eq!(got, 6400 / topics);
}

#[test]
fn role_group_broadcast_reaches_exactly_that_role() {
    let sw = Swarm::spawn(cfg(4000, 4)).unwrap();
    let topics = sw.config().topics;
    let roles: Vec<u8> = (0..4000).map(|i| sw.inspect(i).unwrap().role).collect();
    // paused: delivery happens via flush, bots do not act, so counts are exact
    sw.broadcast(0, topics + ROLE_ROUTER as u32, 5, KIND_DATA).unwrap();
    sw.flush_external();
    let mut routers = 0;
    for id in 0..4000 {
        let v = sw.inspect(id).unwrap();
        if roles[id as usize] == ROLE_ROUTER {
            assert_eq!(v.inbox_pending, 1);
            routers += 1;
        } else {
            assert_eq!(v.inbox_pending, 0, "bot {} role {} got group broadcast", id, roles[id as usize]);
        }
    }
    assert!(routers > 0);
    assert!(sw.broadcast(0, topics + 4, 1, KIND_DATA).is_err());
}

#[test]
fn autonomous_gossip_and_tasks_flow_between_bots() {
    let mut sw = Swarm::spawn(cfg(20_000, 4)).unwrap();
    sw.run_ticks(30);
    let st = sw.stats();
    assert!(st.sent > 0);
    assert!(st.delivered > 0);
    assert!(st.processed > 0);
    // workers receive tasks from coordinators and produce results
    let mut worked = 0;
    let mut received = 0;
    for id in 0..20_000 {
        let v = sw.inspect(id).unwrap();
        if v.mem[1] > 0 {
            received += 1;
        }
        if v.role == ROLE_WORKER && v.task_result != 0 {
            worked += 1;
        }
        assert!(v.outbox_count > 0 || v.role != ROLE_SCOUT, "scout {} never sent", id);
    }
    assert!(received > 10_000, "most bots should have received messages: {}", received);
    assert!(worked > 0, "workers should execute assigned tasks");
}

#[test]
fn neighbour_gossip_on_ring_reaches_neighbours() {
    let mut c = cfg(1000, 2);
    c.role_mix = [1, 0, 0, 0];
    c.topology = Topology::Ring;
    let mut sw = Swarm::spawn(c).unwrap();
    sw.run_ticks(1);
    // tick 0: every scout sends to id+1 or id-1; delivered by the final delivery pass
    let st = sw.stats();
    assert_eq!(st.sent, 1000);
    assert_eq!(st.delivered, 1000);
    // Each scout sends to exactly ONE ring neighbour (id+1 or id-1), so a bot may
    // receive 0, 1 or 2 messages; every delivered message must come from a neighbour.
    let mut total = 0;
    for id in 0..1000u64 {
        let v = sw.inspect(id).unwrap();
        for m in &v.inbox {
            let from = m.from as u64;
            assert!(from == (id + 1) % 1000 || from == (id + 999) % 1000, "bot {} got from {}", id, from);
        }
        total += v.inbox_pending as u64;
    }
    assert_eq!(total, 1000, "every gossip message delivered");
}

#[test]
fn injected_task_is_executed_and_result_reported() {
    let mut sw = Swarm::spawn(quiet(400, 2)).unwrap();
    sw.send(0, 21, 4242, KIND_TASK).unwrap();
    sw.run_ticks(1);
    let w = sw.inspect(21).unwrap();
    assert_ne!(w.task_result, 0);
    assert_eq!(w.last_action, ACT_WORK);
    assert_eq!(w.outbox_count, 1);
    // result message goes to coordinator slot id - id%4 = 20 and is delivered after the tick
    let c = sw.inspect(20).unwrap();
    assert_eq!(c.inbox_pending, 1);
    assert_eq!(c.inbox[0].from, 21);
    assert_eq!(c.inbox[0].kind, KIND_RESULT);
    assert_eq!(c.inbox[0].payload, w.task_result);
}

fn run_checksum(threads: usize, n: u64, ticks: u64) -> (u64, Stats) {
    let mut sw = Swarm::spawn(cfg(n, threads)).unwrap();
    sw.run_ticks(ticks);
    (sw.state_checksum(), sw.stats())
}

#[test]
fn deterministic_across_thread_counts_and_repeatable() {
    let (c1, s1) = run_checksum(1, 50_000, 25);
    for t in [2usize, 3, 5, 8] {
        let (c, s) = run_checksum(t, 50_000, 25);
        assert_eq!(c1, c, "state differs with {} threads", t);
        assert_eq!(s1.delivered, s.delivered);
        assert_eq!(s1.processed, s.processed);
        assert_eq!(s1.sent, s.sent);
    }
    let (c2, _) = run_checksum(8, 50_000, 25);
    assert_eq!(c1, c2);
}

#[test]
fn conservation_delivered_equals_processed_plus_pending() {
    let mut sw = Swarm::spawn(cfg(30_000, 6)).unwrap();
    sw.run_ticks(40);
    let st = sw.stats();
    assert_eq!(st.delivered, st.processed + st.pending_inbox + st.dropped);
    // every bot acted every tick
    assert_eq!(st.actions, 30_000 * 40);
}

#[test]
fn concurrent_external_injections_while_running_are_safe() {
    let mut sw = Swarm::spawn(cfg(20_000, 4)).unwrap();
    sw.start_continuous();
    let shared = sw.shared.clone();
    let _ = shared;
    std::thread::scope(|sc| {
        for t in 0..4u64 {
            let sw = &sw;
            sc.spawn(move || {
                for i in 0..2000u64 {
                    let to = (i * 7 + t * 13) % 20_000;
                    sw.send(t, to, i as u32, KIND_DATA).unwrap();
                    if i % 100 == 0 {
                        let _ = sw.inspect(to);
                        let _ = sw.stats();
                    }
                }
            });
        }
    });
    std::thread::sleep(Duration::from_millis(200));
    sw.pause();
    sw.run_ticks(2);
    let st = sw.stats();
    assert_eq!(st.delivered, st.processed + st.pending_inbox + st.dropped);
    assert!(sw.ticks_done() > 0);
}

#[test]
fn scale_smoke_one_million_plus_live_bots() {
    let n = 2_000_000u64;
    let mut sw = Swarm::spawn(cfg(n, 8)).unwrap();
    sw.run_ticks(5);
    let st = sw.stats();
    assert_eq!(st.bots, n);
    assert_eq!(st.actions, n * 5);
    assert!(st.delivered > 0);
    assert_eq!(st.delivered, st.processed + st.pending_inbox + st.dropped);
    for id in [0, 1, 999_999, 1_000_000, n - 1] {
        let v = sw.inspect(id).unwrap();
        assert_eq!(v.id, id);
        assert_eq!(v.health, 255);
    }
    // cross-swarm direct message at scale
    sw.send(0, n - 1, 31337, KIND_DATA).unwrap();
    let before = sw.inspect(n - 1).unwrap();
    assert!(before.inbox.iter().any(|m| m.payload == 31337 && m.from == 0), "injected message pending");
    sw.run_ticks(1);
    let after = sw.inspect(n - 1).unwrap();
    // the injected message (plus any autonomous traffic) was processed
    assert!(after.mem[1] >= before.mem[1] + before.inbox_pending);
    assert!(!after.inbox.iter().any(|m| m.payload == 31337 && m.from == 0));
}

#[test]
fn rejects_invalid_sizes() {
    assert!(Swarm::spawn(cfg(0, 1)).is_err());
    assert!(Swarm::spawn(cfg(u32::MAX as u64 + 1, 1)).is_err());
}

#[test]
fn outbox_count_saturates_without_corrupting_pending_inbox() {
    // 400 ticks makes busy bots send 256+ messages, so outbox_count (low byte of
    // the packed counters) must saturate at 255 instead of carrying into the
    // pending_inbox count (high byte).
    let n = 5_000u64;
    let mut sw = Swarm::spawn(cfg(n, 4)).unwrap();
    sw.run_ticks(400);
    let st = sw.stats();
    let mut walked = 0u64;
    let mut saturated = 0u64;
    for id in 0..n {
        let v = sw.inspect(id).unwrap();
        walked += v.inbox_pending as u64;
        assert!(v.outbox_count <= 255);
        if v.outbox_count == 255 {
            saturated += 1;
        }
    }
    assert!(saturated > 0, "expected some bots to saturate outbox_count at 255");
    assert_eq!(st.pending_inbox, walked, "pending_inbox counter drifted from real inboxes");
    assert_eq!(st.delivered, st.processed + st.pending_inbox + st.dropped);
}

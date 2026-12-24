use max_bots::*;
use std::time::{Duration, Instant};

struct Args {
    flags: Vec<(String, String)>,
}

impl Args {
    fn get(&self, k: &str) -> Option<&str> {
        self.flags.iter().find(|(a, _)| a == k).map(|(_, v)| v.as_str())
    }
    fn u64(&self, k: &str, d: u64) -> u64 {
        self.get(k).and_then(|v| parse_num(v)).unwrap_or(d)
    }
    fn has(&self, k: &str) -> bool {
        self.flags.iter().any(|(a, _)| a == k)
    }
}

fn parse_num(v: &str) -> Option<u64> {
    let v = v.replace('_', "");
    let (num, mult) = if let Some(x) = v.strip_suffix(['k', 'K']) {
        (x.to_string(), 1_000f64)
    } else if let Some(x) = v.strip_suffix(['m', 'M']) {
        (x.to_string(), 1_000_000f64)
    } else if let Some(x) = v.strip_suffix(['g', 'G']) {
        (x.to_string(), 1_000_000_000f64)
    } else {
        (v.clone(), 1f64)
    };
    num.parse::<f64>().ok().map(|f| (f * mult) as u64)
}

fn parse_args(args: &[String]) -> Args {
    let mut flags = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(k) = a.strip_prefix("--") {
            if let Some((k, v)) = k.split_once('=') {
                flags.push((k.to_string(), v.to_string()));
            } else if i + 1 < args.len() && !args[i + 1].starts_with("--") {
                flags.push((k.to_string(), args[i + 1].clone()));
                i += 1;
            } else {
                flags.push((k.to_string(), "true".to_string()));
            }
        }
        i += 1;
    }
    Args { flags }
}

fn config_from(a: &Args, bots: u64) -> Result<Config, String> {
    let mut c = Config::new(bots);
    if let Some(t) = a.get("threads") {
        c.threads = parse_num(t).unwrap_or(c.threads as u64) as usize;
    }
    if let Some(t) = a.get("topics") {
        c.topics = parse_num(t).unwrap_or(64) as u32;
    }
    if let Some(t) = a.get("topology") {
        c.topology = Topology::parse(t).ok_or(format!("unknown topology {}", t))?;
    }
    if let Some(r) = a.get("roles") {
        c.role_mix = parse_roles(r).ok_or(format!("unknown roles {}", r))?;
    }
    c.relay = a.has("relay");
    c.coord_broadcast = a.has("coord-broadcast");
    Ok(c)
}

fn mib(b: u64) -> f64 {
    b as f64 / (1024.0 * 1024.0)
}

fn usage() {
    println!(
        "max-bots - maximum-density autonomous bot swarm engine

USAGE:
  max-bots run   --bots N [--ticks T | --seconds D] [--threads K] [--topology ring|smallworld|random] [--roles mixed|scout|worker|router|coordinator|a,b,c,d] [--topics N] [--relay] [--coord-broadcast] [--inspect ID]
  max-bots bench [--sizes 100k,1m,10m] [--ticks T] [--threads K] [--max-frac F] [--max-bots N] [--relay] [--json FILE]
  max-bots serve [--bots N] [--port P] [--bind ADDR] [--threads K] [--paused]
  max-bots layout
"
    );
}

fn cmd_run(a: &Args) -> Result<(), String> {
    let bots = a.u64("bots", 100_000);
    let cfg = config_from(a, bots)?;
    let mut sw = Swarm::spawn(cfg)?;
    let t0 = Instant::now();
    let ticks = if let Some(s) = a.get("seconds") {
        let d: f64 = s.parse().map_err(|_| "bad --seconds")?;
        sw.run_for(Duration::from_secs_f64(d))
    } else {
        let t = a.u64("ticks", 10);
        sw.run_ticks(t);
        t
    };
    let dt = t0.elapsed().as_secs_f64();
    let st = sw.stats();
    println!("bots:               {}", st.bots);
    println!("threads:            {}", st.threads);
    println!("topology:           {}", cfg.topology.name());
    println!("spawn_time_s:       {:.4}", sw.spawn_time().as_secs_f64());
    println!("ticks:              {} (requested/completed {})", st.ticks, ticks);
    println!("elapsed_s:          {:.4}", dt);
    println!("bot_ticks_per_s:    {:.0}", st.bot_ticks as f64 / dt.max(1e-9));
    println!("messages_sent:      {}", st.sent);
    println!("messages_delivered: {}", st.delivered);
    println!("messages_processed: {}", st.processed);
    println!("messages_dropped:   {}", st.dropped);
    println!("delivered_per_s:    {:.0}", st.delivered as f64 / dt.max(1e-9));
    println!("rss_mib:            {:.2}", mib(st.rss_bytes));
    println!("peak_rss_mib:       {:.2}", mib(st.hwm_bytes));
    println!("bytes_per_bot_rss:  {:.3}", (st.rss_bytes.saturating_sub(sw.baseline_rss())) as f64 / st.bots as f64);
    if let Some(id) = a.get("inspect") {
        let id: u64 = id.parse().map_err(|_| "bad --inspect")?;
        match sw.inspect(id) {
            Some(v) => println!("bot: {}", v.to_json()),
            None => println!("bot {} not found", id),
        }
    }
    Ok(())
}

struct Row {
    bots: u64,
    threads: usize,
    spawn_s: f64,
    rss: u64,
    hwm: u64,
    base: u64,
    ticks: u64,
    elapsed: f64,
    bot_tps: f64,
    delivered: u64,
    processed: u64,
    sent: u64,
    dropped: u64,
    dps: f64,
    state_bytes: u64,
    pool_bytes: u64,
}

fn measure(cfg: Config, ticks: u64) -> Result<Row, String> {
    let base = rss_bytes();
    let mut sw = Swarm::spawn(cfg)?;
    let spawn_s = sw.spawn_time().as_secs_f64();
    let rss_spawn = rss_bytes();
    let t0 = Instant::now();
    sw.run_ticks(ticks);
    let elapsed = t0.elapsed().as_secs_f64();
    let st = sw.stats();
    let rss = rss_bytes().max(rss_spawn);
    Ok(Row {
        bots: st.bots,
        threads: st.threads,
        spawn_s,
        rss,
        hwm: hwm_bytes(),
        base,
        ticks: st.ticks,
        elapsed,
        bot_tps: st.bot_ticks as f64 / elapsed.max(1e-9),
        delivered: st.delivered,
        processed: st.processed,
        sent: st.sent,
        dropped: st.dropped,
        dps: st.delivered as f64 / elapsed.max(1e-9),
        state_bytes: st.state_bytes,
        pool_bytes: st.pool_bytes + st.buffer_bytes,
    })
}

fn cmd_bench(a: &Args) -> Result<(), String> {
    let ticks = a.u64("ticks", 20);
    let sizes: Vec<u64> = a
        .get("sizes")
        .unwrap_or("100k,1m,10m")
        .split(',')
        .filter_map(parse_num)
        .collect();
    let frac: f64 = a.get("max-frac").and_then(|v| v.parse().ok()).unwrap_or(0.65);
    let avail0 = mem_available_bytes();
    println!("# max-bots benchmark");
    println!("mem_available_start_bytes: {}", avail0);
    println!("ticks_per_size: {}", ticks);
    let mut rows = Vec::new();
    for n in &sizes {
        let cfg = config_from(a, *n)?;
        let r = measure(cfg, ticks)?;
        print_row(&r);
        rows.push(r);
    }
    // Find the maximum safe live count.
    if !a.has("no-max") {
        let avail = mem_available_bytes();
        let budget = (avail as f64 * frac) as u64;
        let mut target = a.u64("max-bots", 0);
        if target == 0 {
            // probe bytes per bot from the largest size, add pools margin of 30%
            let probe = rows.last();
            let bpb = probe
                .map(|r| (r.rss.saturating_sub(r.base)) as f64 / r.bots as f64)
                .unwrap_or(BYTES_PER_BOT_STRUCTURAL as f64)
                .max(BYTES_PER_BOT_STRUCTURAL as f64);
            target = (budget as f64 / (bpb * 1.15)) as u64;
        }
        target = target.min(u32::MAX as u64 - 1);
        // step down until it fits the budget
        loop {
            let avail = mem_available_bytes();
            let budget = (avail as f64 * frac) as u64;
            println!("# max attempt: bots={} budget_bytes={} mem_available={}", target, budget, avail);
            let cfg = config_from(a, target)?;
            let r = measure(cfg, ticks)?;
            let used = r.hwm.saturating_sub(r.base);
            if used <= budget || a.get("max-bots").is_some() {
                print_row(&r);
                rows.push(r);
                break;
            }
            target = (target as f64 * (budget as f64 / used as f64) * 0.97) as u64;
        }
    }
    println!("\n| bots | threads | spawn s | RSS MiB | peak RSS MiB | bytes/bot (RSS delta) | structural bytes/bot | ticks | ticks/s (swarm) | bot ticks/s | delivered msgs | delivered msgs/s | processed | dropped |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
    for r in &rows {
        println!(
            "| {} | {} | {:.3} | {:.1} | {:.1} | {:.2} | {:.2} | {} | {:.2} | {:.3e} | {} | {:.3e} | {} | {} |",
            r.bots,
            r.threads,
            r.spawn_s,
            mib(r.rss),
            mib(r.hwm),
            (r.rss.saturating_sub(r.base)) as f64 / r.bots as f64,
            r.state_bytes as f64 / r.bots as f64,
            r.ticks,
            r.ticks as f64 / r.elapsed.max(1e-9),
            r.bot_tps,
            r.delivered,
            r.dps,
            r.processed,
            r.dropped
        );
    }
    if let Some(f) = a.get("json") {
        let mut s = String::from("[");
        for (i, r) in rows.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!(
                "{{\"bots\":{},\"threads\":{},\"spawn_s\":{},\"rss_bytes\":{},\"peak_rss_bytes\":{},\"baseline_rss_bytes\":{},\"ticks\":{},\"elapsed_s\":{},\"bot_ticks_per_s\":{},\"sent\":{},\"delivered\":{},\"processed\":{},\"dropped\":{},\"delivered_per_s\":{},\"state_bytes\":{},\"pool_and_buffer_bytes\":{}}}",
                r.bots, r.threads, r.spawn_s, r.rss, r.hwm, r.base, r.ticks, r.elapsed, r.bot_tps, r.sent, r.delivered, r.processed, r.dropped, r.dps, r.state_bytes, r.pool_bytes
            ));
        }
        s.push(']');
        std::fs::write(f, s).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn print_row(r: &Row) {
    println!(
        "bots={} threads={} spawn_s={:.3} rss_bytes={} peak_rss_bytes={} baseline_rss_bytes={} bytes_per_bot_rss={:.3} ticks={} elapsed_s={:.3} bot_ticks_per_s={:.0} sent={} delivered={} processed={} dropped={} delivered_per_s={:.0} pool_bytes={}",
        r.bots,
        r.threads,
        r.spawn_s,
        r.rss,
        r.hwm,
        r.base,
        (r.rss.saturating_sub(r.base)) as f64 / r.bots as f64,
        r.ticks,
        r.elapsed,
        r.bot_tps,
        r.sent,
        r.delivered,
        r.processed,
        r.dropped,
        r.dps,
        r.pool_bytes
    );
}

fn cmd_serve(a: &Args) -> Result<(), String> {
    let bots = a.u64("bots", 100_000);
    let cfg = config_from(a, bots)?;
    let mut sw = Swarm::spawn(cfg)?;
    let port = a.u64("port", 8787);
    let bind = a.get("bind").unwrap_or("127.0.0.1").to_string();
    if !a.has("paused") {
        sw.start_continuous();
    }
    http::serve(sw, &format!("{}:{}", bind, port)).map_err(|e| e.to_string())
}

fn cmd_layout() {
    println!("per-bot columns (Structure of Arrays):");
    println!("  role           u8   1  role/behavior type");
    println!("  energy         u8   1");
    println!("  health         u8   1");
    println!("  status_action  u8   1  status (2 bits) + last action (3 bits)");
    println!("  memory         2xu32 8  memory registers");
    println!("  goal           u32  4  goal/task slot");
    println!("  task_result    u32  4");
    println!("  counters       u16  2  pending inbox count + saturating outbox count");
    println!("  inbox_head     u32  4  head link of the bot's inbox");
    println!("  total              26 bytes per bot (+ shared 16-byte message nodes only while queued)");
    println!("  bot id is implicit: the bot's index in the arrays");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        usage();
        std::process::exit(1);
    }
    let a = parse_args(&args[2..]);
    let res = match args[1].as_str() {
        "run" => cmd_run(&a),
        "bench" => cmd_bench(&a),
        "serve" => cmd_serve(&a),
        "layout" => {
            cmd_layout();
            Ok(())
        }
        "help" | "--help" | "-h" => {
            usage();
            Ok(())
        }
        other => Err(format!("unknown command {}", other)),
    };
    if let Err(e) = res {
        eprintln!("error: {}", e);
        std::process::exit(2);
    }
}

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_max-bots")
}

fn field(out: &str, key: &str) -> String {
    out.lines()
        .find(|l| l.starts_with(key))
        .map(|l| l.split_whitespace().last().unwrap_or("").to_string())
        .unwrap_or_default()
}

#[test]
fn cli_run_reports_stats() {
    let o = Command::new(bin()).args(["run", "--bots", "50000", "--ticks", "5", "--inspect", "123"]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let s = String::from_utf8_lossy(&o.stdout);
    assert_eq!(field(&s, "bots:"), "50000");
    assert!(s.contains("ticks:              5 "), "{}", s);
    assert!(s.contains("messages_delivered:"));
    assert!(s.contains("bot: {\"id\":123"));
}

#[test]
fn cli_run_seconds_and_errors() {
    let o = Command::new(bin()).args(["run", "--bots", "10000", "--seconds", "0.3", "--topology", "ring"]).output().unwrap();
    assert!(o.status.success());
    let s = String::from_utf8_lossy(&o.stdout);
    let t: u64 = s.lines().find(|l| l.starts_with("ticks:")).unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    assert!(t > 0);
    let bad = Command::new(bin()).args(["run", "--bots", "100", "--topology", "nope"]).output().unwrap();
    assert!(!bad.status.success());
    let none = Command::new(bin()).output().unwrap();
    assert!(!none.status.success());
}

#[test]
fn cli_bench_small() {
    let o = Command::new(bin()).args(["bench", "--sizes", "10k,100k", "--ticks", "3", "--max-bots", "200k"]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let s = String::from_utf8_lossy(&o.stdout);
    assert!(s.contains("| bots |"));
    assert!(s.contains("| 200000 |"));
}

fn request(port: u16, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let req = format!(
        "{} {} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        method, path, body.len(), body
    );
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let code: u16 = resp.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = resp.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (code, body)
}

fn json_num(body: &str, key: &str) -> u64 {
    max_bots::json_u64(body, key).unwrap_or_else(|| panic!("missing {} in {}", key, body))
}

#[test]
fn http_api_endpoints() {
    let port = 18700 + (std::process::id() % 500) as u16;
    let mut child = Command::new(bin())
        .args(["serve", "--bots", "20000", "--port", &port.to_string(), "--paused", "--threads", "4"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    let t0 = Instant::now();
    loop {
        line.clear();
        if out.read_line(&mut line).unwrap() == 0 || line.contains("listening") {
            break;
        }
        if t0.elapsed() > Duration::from_secs(20) {
            panic!("server did not start");
        }
    }
    let result = std::panic::catch_unwind(|| {
        let (c, b) = request(port, "GET", "/health", "");
        assert_eq!(c, 200);
        assert!(b.contains("\"ok\":true"));
        assert_eq!(json_num(&b, "bots"), 20000);

        let (c, b) = request(port, "GET", "/bots/15", "");
        assert_eq!(c, 200);
        assert_eq!(json_num(&b, "id"), 15);
        assert!(b.contains("\"memory\""));
        let (c, _) = request(port, "GET", "/bots/20000", "");
        assert_eq!(c, 404);
        let (c, _) = request(port, "GET", "/bots/abc", "");
        assert_eq!(c, 400);

        // direct message
        let (c, b) = request(port, "POST", "/message", "{\"from\":1,\"to\":15,\"payload\":424242}");
        assert_eq!(c, 200, "{}", b);
        let (_, b) = request(port, "GET", "/bots/15", "");
        assert_eq!(json_num(&b, "inbox_pending"), 1, "{}", b);
        assert!(b.contains("\"payload\":424242"));
        let (c, _) = request(port, "POST", "/message", "{\"to\":999999}");
        assert_eq!(c, 404);
        let (c, _) = request(port, "POST", "/message", "{}");
        assert_eq!(c, 400);

        let (c, _) = request(port, "POST", "/run", "{\"ticks\":1}");
        assert_eq!(c, 200);
        let (_, b) = request(port, "GET", "/bots/15", "");
        // the injected message was processed (autonomous traffic may have arrived since)
        assert!(!b.contains("\"payload\":424242"), "{}", b);
        assert!(b.contains("\"memory\":["));
        let m1: u64 = b.split("\"memory\":[").nth(1).unwrap().split(']').next().unwrap().split(',').nth(1).unwrap().trim().parse().unwrap();
        assert!(m1 >= 1, "{}", b);

        // topic broadcast: topic 3 -> ids 3, 67, ... (topics=64)
        let (_, before) = request(port, "GET", "/stats", "");
        let d0 = json_num(&before, "messages_delivered");
        let (c, _) = request(port, "POST", "/broadcast", "{\"topic\":3,\"payload\":77}");
        assert_eq!(c, 200);
        let (_, after) = request(port, "GET", "/stats", "");
        let d1 = json_num(&after, "messages_delivered");
        // 20000/64 = 312.5 -> 313 subscribers (ids 3..19971)
        assert_eq!(d1 - d0, 313, "{} {}", before, after);
        let (_, b) = request(port, "GET", "/bots/67", "");
        // subscriber holds the broadcast (plus possibly autonomous traffic from tick 1)
        assert!(json_num(&b, "inbox_pending") >= 1, "{}", b);
        assert!(b.contains("\"broadcast_topic\":3"));
        let (_, b) = request(port, "GET", "/bots/68", "");
        assert_eq!(json_num(&b, "inbox_pending"), 0);

        // stats
        let (c, b) = request(port, "GET", "/stats", "");
        assert_eq!(c, 200);
        assert_eq!(json_num(&b, "ticks"), 1);
        assert!(json_num(&b, "rss_bytes") > 0);

        // resume/pause live ticking
        let (c, _) = request(port, "POST", "/resume", "");
        assert_eq!(c, 200);
        std::thread::sleep(Duration::from_millis(300));
        let (_, b) = request(port, "POST", "/pause", "");
        assert!(json_num(&b, "ticks") > 1, "{}", b);

        // scale
        let (c, b) = request(port, "POST", "/scale", "{\"bots\":50000}");
        assert_eq!(c, 200, "{}", b);
        let (_, b) = request(port, "GET", "/health", "");
        assert_eq!(json_num(&b, "bots"), 50000);
        let (c, b) = request(port, "POST", "/scale", "{\"bots\":4000000000}");
        assert_eq!(c, 400, "{}", b);

        let (c, _) = request(port, "GET", "/nope", "");
        assert_eq!(c, 404);
        let (c, _) = request(port, "POST", "/stats", "");
        assert_eq!(c, 405);
    });
    let _ = child.kill();
    let _ = child.wait();
    if let Err(e) = result {
        std::panic::resume_unwind(e);
    }
}

/// `--seconds` must terminate cleanly (regression: workers used to deadlock on pause).
#[test]
fn cli_run_seconds_always_exits_cleanly() {
    for i in 0..40 {
        let bots = if i % 2 == 0 { "10000" } else { "250000" };
        let threads = ["1", "2", "3", "8"][i % 4];
        let secs = ["0", "0.01", "0.05", "0.3"][i % 4];
        let topo = ["ring", "smallworld", "random"][i % 3];
        let t0 = Instant::now();
        let mut child = Command::new(bin())
            .args(["run", "--bots", bots, "--seconds", secs, "--threads", threads, "--topology", topo])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if t0.elapsed() > Duration::from_secs(20) {
                let _ = child.kill();
                panic!("run --seconds {} hung (bots {}, threads {}, {})", secs, bots, threads, topo);
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(status.success());
        let mut s = String::new();
        child.stdout.take().unwrap().read_to_string(&mut s).unwrap();
        assert!(s.contains("ticks:"), "{}", s);
    }
}

/// Pause/resume cycles and concurrent inspection through the library API must not deadlock.
#[test]
fn library_pause_resume_cycles_exit_cleanly() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for t in 1..=4usize {
            let mut c = max_bots::Config::new(50_000);
            c.threads = t;
            let mut sw = max_bots::Swarm::spawn(c).unwrap();
            for _ in 0..50 {
                sw.start_continuous();
                std::thread::scope(|sc| {
                    for _ in 0..3 {
                        let sw = &sw;
                        sc.spawn(move || {
                            for j in 0..200u64 {
                                let _ = sw.inspect(j * 97 % 50_000);
                                let _ = sw.stats();
                            }
                        });
                    }
                });
                sw.pause();
                let _ = sw.run_for(Duration::from_millis(2));
            }
            assert!(sw.ticks_done() > 0);
        }
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(120)).expect("pause/resume deadlocked");
}

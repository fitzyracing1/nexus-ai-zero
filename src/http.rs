//! Minimal zero-dependency HTTP/1.1 server exposing the live swarm.

use crate::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Server {
    pub swarm: Mutex<Swarm>,
    pub stop: AtomicBool,
    pub started: Instant,
    pub requests: AtomicU64,
}

fn respond(stream: &mut TcpStream, code: u16, body: &str) {
    let reason = match code {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        code,
        reason,
        body.len(),
        body
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn handle(server: &Server, stream: TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });
    let mut w = stream;
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        return;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let mut content_length = 0usize;
    loop {
        let mut h = String::new();
        match reader.read_line(&mut h) {
            Ok(0) => break,
            Ok(_) => {
                if h == "\r\n" || h == "\n" {
                    break;
                }
                let lower = h.to_ascii_lowercase();
                if let Some(v) = lower.strip_prefix("content-length:") {
                    content_length = v.trim().parse().unwrap_or(0);
                }
            }
            Err(_) => return,
        }
    }
    let mut body = vec![0u8; content_length.min(1 << 20)];
    if !body.is_empty() && reader.read_exact(&mut body).is_err() {
        return;
    }
    let body = String::from_utf8_lossy(&body).to_string();
    server.requests.fetch_add(1, Ordering::Relaxed);
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target.clone(), String::new()),
    };
    let params = format!("{}&{}", body, query);
    let (code, out) = route(server, &method, &path, &params);
    respond(&mut w, code, &out);
}

fn err(msg: &str) -> String {
    format!("{{\"error\":\"{}\"}}", json_escape(msg))
}

fn route(server: &Server, method: &str, path: &str, params: &str) -> (u16, String) {
    let mut sw = server.swarm.lock().unwrap();
    match (method, path) {
        ("GET", "/") => (
            200,
            "{\"service\":\"max-bots\",\"endpoints\":[\"GET /health\",\"GET /stats\",\"GET /bots/{id}\",\"POST /message\",\"POST /broadcast\",\"POST /scale\",\"POST /run\",\"POST /pause\",\"POST /resume\"]}".into(),
        ),
        ("GET", "/health") => (
            200,
            format!(
                "{{\"ok\":true,\"bots\":{},\"running\":{},\"uptime_s\":{:.3}}}",
                sw.bots(),
                sw.is_running(),
                server.started.elapsed().as_secs_f64()
            ),
        ),
        ("GET", "/stats") => (200, sw.stats().to_json()),
        ("GET", p) if p.starts_with("/bots/") => {
            let id = &p[6..];
            match id.parse::<u64>() {
                Ok(id) => match sw.inspect(id) {
                    Some(v) => (200, v.to_json()),
                    None => (404, err(&format!("unknown bot id {}", id))),
                },
                Err(_) => (400, err("bot id must be an unsigned integer")),
            }
        }
        ("POST", "/message") => {
            let to = json_u64(params, "to");
            let from = json_u64(params, "from").unwrap_or(u32::MAX as u64);
            let payload = json_u64(params, "payload").unwrap_or(0) as u32;
            let kind = json_str(params, "kind").and_then(kind_from_str).unwrap_or(KIND_INJECT);
            match to {
                None => (400, err("missing 'to'")),
                Some(to) => match sw.send(from, to, payload, kind) {
                    Ok(()) => {
                        sw.flush_external();
                        (200, format!("{{\"queued\":true,\"to\":{},\"payload\":{}}}", to, payload))
                    }
                    Err(e) => (404, err(&e)),
                },
            }
        }
        ("POST", "/broadcast") => {
            let topic = json_u64(params, "topic");
            let from = json_u64(params, "from").unwrap_or(u32::MAX as u64);
            let payload = json_u64(params, "payload").unwrap_or(0) as u32;
            let kind = json_str(params, "kind").and_then(kind_from_str).unwrap_or(KIND_INJECT);
            match topic {
                None => (400, err("missing 'topic'")),
                Some(t) => match sw.broadcast(from, t as u32, payload, kind) {
                    Ok(()) => {
                        sw.flush_external();
                        (200, format!("{{\"queued\":true,\"topic\":{},\"payload\":{}}}", t, payload))
                    }
                    Err(e) => (404, err(&e)),
                },
            }
        }
        ("POST", "/run") => {
            let ticks = json_u64(params, "ticks").unwrap_or(1);
            let was = sw.is_running();
            if was {
                sw.pause();
            }
            let t0 = Instant::now();
            sw.run_ticks(ticks);
            let dt = t0.elapsed().as_secs_f64();
            if was {
                sw.start_continuous();
            }
            (200, format!("{{\"ran_ticks\":{},\"seconds\":{:.6},\"stats\":{}}}", ticks, dt, sw.stats().to_json()))
        }
        ("POST", "/pause") => {
            sw.pause();
            (200, sw.stats().to_json())
        }
        ("POST", "/resume") => {
            sw.start_continuous();
            (200, sw.stats().to_json())
        }
        ("POST", "/scale") => {
            let bots = json_u64(params, "bots");
            match bots {
                None | Some(0) => (400, err("missing or zero 'bots'")),
                Some(n) => {
                    if n > u32::MAX as u64 {
                        return (400, err("bots must be <= 2^32-1"));
                    }
                    let avail = mem_available_bytes();
                    let need = n * (BYTES_PER_BOT_STRUCTURAL as u64 + 8);
                    if avail > 0 && need > avail / 100 * 80 {
                        return (400, err(&format!("refusing to scale to {}: needs ~{} bytes but only {} available", n, need, avail)));
                    }
                    let was = sw.is_running();
                    if was {
                        sw.pause();
                    }
                    let mut cfg = *sw.config();
                    cfg.bots = n;
                    match Swarm::spawn(cfg) {
                        Ok(mut ns) => {
                            if was {
                                ns.start_continuous();
                            }
                            *sw = ns;
                            (200, format!("{{\"scaled\":true,\"bots\":{},\"note\":\"swarm rebuilt with fresh state\"}}", n))
                        }
                        Err(e) => (400, err(&e)),
                    }
                }
            }
        }
        ("POST", "/shutdown") => {
            server.stop.store(true, Ordering::SeqCst);
            (200, "{\"stopping\":true}".into())
        }
        (_, "/health") | (_, "/stats") | (_, "/message") | (_, "/broadcast") | (_, "/scale") | (_, "/run") => {
            (405, err("method not allowed"))
        }
        _ => (404, err("not found")),
    }
}

/// Serve until POST /shutdown (or the process is killed).
pub fn serve(swarm: Swarm, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let server = Arc::new(Server {
        swarm: Mutex::new(swarm),
        stop: AtomicBool::new(false),
        started: Instant::now(),
        requests: AtomicU64::new(0),
    });
    println!("{{\"listening\":\"{}\"}}", listener.local_addr()?);
    use std::io::Write as _;
    let _ = std::io::stdout().flush();
    let mut workers = Vec::new();
    while !server.stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let s = server.clone();
                workers.push(std::thread::spawn(move || handle(&s, stream)));
                if workers.len() > 256 {
                    for w in workers.drain(..) {
                        let _ = w.join();
                    }
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => break,
        }
    }
    Ok(())
}

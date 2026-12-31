#![forbid(unsafe_code)]
//! `watchdog-loadtest`: real concurrent HTTP/1.1 and raw TCP load generator
//! supporting steady, cardinality-bomb, and poison-clock workloads.

use std::env;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Opts {
    proto: String,
    mode: String,
    addr: String,
    stats_addr: String,
    threads: usize,
    batches_per_thread: usize,
    batch_size: usize,
    series: usize,
    ooo_pct: usize,
    dup_pct: usize,
}

fn main() {
    let opts = parse_opts();
    let total_span_ms = (opts.batches_per_thread * opts.batch_size) as i64 * 10;
    let now_base = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(1_767_139_200_000)
        .saturating_sub(total_span_ms + 5_000);

    let latencies = Arc::new(Mutex::new(Vec::<u64>::with_capacity(
        opts.threads * opts.batches_per_thread,
    )));
    let errors = Arc::new(Mutex::new(0u64));
    let total_points = (opts.threads * opts.batches_per_thread * opts.batch_size) as u64;

    let started = Instant::now();
    let mut handles = Vec::with_capacity(opts.threads);
    for tid in 0..opts.threads {
        let proto = opts.proto.clone();
        let mode = opts.mode.clone();
        let addr = opts.addr.clone();
        let lats = Arc::clone(&latencies);
        let errs = Arc::clone(&errors);
        let batches = opts.batches_per_thread;
        let bsize = opts.batch_size;
        let series_cnt = opts.series;
        let ooo_pct = opts.ooo_pct;
        let dup_pct = opts.dup_pct;

        handles.push(thread::spawn(move || {
            let mut local_lats = Vec::with_capacity(batches);
            let mut local_errs = 0u64;
            let mut stream = TcpStream::connect(&addr).ok();
            if let Some(ref s) = stream {
                let _ = s.set_nodelay(true);
                let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
                let _ = s.set_write_timeout(Some(Duration::from_secs(10)));
            }

            for b in 0..batches {
                if proto == "tcp" {
                    let t0 = Instant::now();
                    let mut batch_ok = true;
                    for j in 0..bsize {
                        let seq = (b * bsize + j) as i64;
                        let line = build_line(tid, seq, bsize, j, series_cnt, ooo_pct, dup_pct, &mode, now_base);
                        if !send_tcp_line(&mut stream, &addr, &line) {
                            batch_ok = false;
                            local_errs += 1;
                            stream = TcpStream::connect(&addr).ok();
                            break;
                        }
                    }
                    if batch_ok {
                        local_lats.push(t0.elapsed().as_micros() as u64);
                    }
                } else {
                    let mut body = String::with_capacity(bsize * 80);
                    let mut prev_sid = 0usize;
                    let mut prev_ts = now_base;
                    for j in 0..bsize {
                        let seq = (b * bsize + j) as i64;
                        let sid = (tid * 31 + b + j) % series_cnt;
                        let is_ooo = (seq as usize * 37 + tid * 13) % 100 < ooo_pct;
                        let is_dup = dup_pct > 0 && j > 0 && (seq as usize * 17) % 100 < dup_pct;
                        let (eff_sid, ts) = if is_dup {
                            (prev_sid, prev_ts)
                        } else if is_ooo {
                            (sid, now_base + seq * 10 - 12_000)
                        } else {
                            (sid, now_base + seq * 10)
                        };
                        let eff_part = eff_sid % 4;
                        prev_sid = eff_sid;
                        prev_ts = ts;
                        let val = if j % 4 == 0 { 42.5 } else { 42.0 };
                        match mode.as_str() {
                            "cardinality-bomb" => {
                                body.push_str(&format!(
                                    "bomb.latency_ms,tenant=noisy,tier=low,region=us-west,user_id=u{tid}_{seq},partition=p{eff_part} {val} {ts}\n"
                                ));
                            }
                            "poison-clock" if eff_part == 3 => {
                                let poison_ts = ts + 35_000;
                                body.push_str(&format!(
                                    "load.latency_ms,service=checkout,partition=p3 {val} {poison_ts}\n"
                                ));
                            }
                            _ => {
                                body.push_str(&format!(
                                    "load.latency_ms,service=checkout,series=s{eff_sid},partition=p{eff_part} {val} {ts}\n"
                                ));
                            }
                        }
                    }

                    let t0 = Instant::now();
                    if send_post_line(&mut stream, &addr, &body) {
                        local_lats.push(t0.elapsed().as_micros() as u64);
                    } else {
                        local_errs += 1;
                        stream = TcpStream::connect(&addr).ok();
                    }
                }
            }

            lats.lock().unwrap().extend(local_lats);
            *errs.lock().unwrap() += local_errs;
        }));
    }

    for h in handles {
        let _ = h.join();
    }
    let elapsed = started.elapsed().as_secs_f64();
    let mut lats = latencies.lock().unwrap();
    lats.sort_unstable();
    let err_count = *errors.lock().unwrap();

    let pct = |p: f64| -> f64 {
        if lats.is_empty() {
            return 0.0;
        }
        let idx = ((lats.len() as f64 - 1.0) * p).round() as usize;
        lats[idx.min(lats.len() - 1)] as f64 / 1_000.0
    };

    let stats_body = fetch_get(&opts.stats_addr, "/v1/stats");
    println!(
        "loadtest ({}/{}): points={} batches={} errors={} elapsed={:.3}s throughput={:.0} pts/s batch_p50={:.2}ms batch_p95={:.2}ms batch_p99={:.2}ms max={:.2}ms",
        opts.proto,
        opts.mode,
        total_points,
        opts.threads * opts.batches_per_thread,
        err_count,
        elapsed,
        total_points as f64 / elapsed,
        pct(0.50),
        pct(0.95),
        pct(0.99),
        pct(1.0),
    );
    println!("stats: {stats_body}");
}

#[allow(clippy::too_many_arguments)]
fn build_line(
    tid: usize,
    seq: i64,
    _bsize: usize,
    j: usize,
    series_cnt: usize,
    ooo_pct: usize,
    dup_pct: usize,
    mode: &str,
    now_base: i64,
) -> String {
    let sid = (tid * 31 + seq as usize) % series_cnt;
    let is_ooo = (seq as usize * 37 + tid * 13) % 100 < ooo_pct;
    let _is_dup = dup_pct > 0 && j > 0 && (seq as usize * 17) % 100 < dup_pct;
    let ts = if is_ooo {
        now_base + seq * 10 - 12_000
    } else {
        now_base + seq * 10
    };
    let part = sid % 4;
    let val = if j % 4 == 0 { 42.5 } else { 42.0 };
    if mode == "cardinality-bomb" {
        format!("bomb.latency_ms,tenant=noisy,tier=low,user_id=u{tid}_{seq},partition=p{part} {val} {ts}\n")
    } else {
        format!("load.latency_ms,service=checkout,series=s{sid},partition=p{part} {val} {ts}\n")
    }
}

fn send_tcp_line(stream_opt: &mut Option<TcpStream>, addr: &str, line: &str) -> bool {
    if stream_opt.is_none() {
        *stream_opt = TcpStream::connect(addr).ok();
    }
    let Some(stream) = stream_opt.as_mut() else {
        return false;
    };
    if stream.write_all(line.as_bytes()).is_err() {
        return false;
    }
    let mut reader = BufReader::new(stream.try_clone().ok().unwrap());
    let mut resp = String::new();
    match reader.read_line(&mut resp) {
        Ok(n) if n > 0 => {
            resp.starts_with("ACK ") || resp.starts_with("SHED ") || resp.starts_with("THROTTLE ")
        }
        _ => false,
    }
}

fn send_post_line(stream_opt: &mut Option<TcpStream>, addr: &str, body: &str) -> bool {
    if stream_opt.is_none() {
        *stream_opt = TcpStream::connect(addr).ok();
    }
    let Some(stream) = stream_opt.as_mut() else {
        return false;
    };
    let req = format!(
        "POST /v1/ingest/line HTTP/1.1\r\nHost: {addr}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
        body.len()
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    read_http_status_ok(stream)
}

fn read_http_status_ok(stream: &mut TcpStream) -> bool {
    let mut buf = Vec::with_capacity(512);
    let mut tmp = [0u8; 512];
    let header_end = loop {
        let n = match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return false,
            Ok(n) => n,
        };
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_double_crlf(&buf) {
            break pos + 4;
        }
        if buf.len() > 16 * 1024 {
            return false;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let ok = head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.1 202");
    let content_len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let mut have = buf.len().saturating_sub(header_end);
    while have < content_len {
        let n = match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return false,
            Ok(n) => n,
        };
        have += n;
    }
    ok
}

fn fetch_get(addr: &str, path: &str) -> String {
    let mut stream = match TcpStream::connect(addr) {
        Ok(s) => s,
        Err(e) => return format!("connect_error: {e}"),
    };
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(req.as_bytes());
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    resp.split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or(resp)
}

fn find_double_crlf(data: &[u8]) -> Option<usize> {
    data.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_opts() -> Opts {
    let args: Vec<String> = env::args().collect();
    let get = |flag: &str, default: &str| -> String {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].clone())
            .unwrap_or_else(|| default.to_string())
    };
    let addr = get("--addr", "127.0.0.1:8080");
    let stats_addr = get("--stats-addr", &addr);
    Opts {
        proto: get("--proto", "http"),
        mode: get("--mode", "steady"),
        addr,
        stats_addr,
        threads: get("--threads", "4").parse().unwrap_or(4),
        batches_per_thread: get("--batches", "100").parse().unwrap_or(100),
        batch_size: get("--batch-size", "200").parse().unwrap_or(200),
        series: get("--series", "64").parse().unwrap_or(64),
        ooo_pct: get("--ooo-pct", "5").parse().unwrap_or(5),
        dup_pct: get("--dup-pct", "2").parse().unwrap_or(2),
    }
}

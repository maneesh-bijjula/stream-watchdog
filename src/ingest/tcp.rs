//! Raw TCP line-protocol listener with explicit backpressure frames:
//! - `ACK <accepted> <rolled_up> <deduped> <side_output> <drift>\n`
//! - `THROTTLE <retry_ms> <reason>\n`
//! - `SHED <count> <reason>\n`
//! - `ERR <message>\n`

use crate::core::line::parse_line;
use crate::engine::{now_ms, WatchdogEngine};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

const MAX_TCP_LINE_BYTES: usize = 64 * 1024;
const TCP_READ_TIMEOUT: Duration = Duration::from_secs(30);
const TCP_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

pub fn serve_tcp(listener: TcpListener, engine: Arc<WatchdogEngine>, shutdown: Arc<AtomicBool>) {
    let _ = listener.set_nonblocking(true);
    let workers = engine.config.worker_threads.max(1);
    let (tx, rx) = mpsc::sync_channel::<TcpStream>(workers.saturating_mul(32));
    let rx = Arc::new(Mutex::new(rx));

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let rx_c = Arc::clone(&rx);
        let eng_c = Arc::clone(&engine);
        let sh_c = Arc::clone(&shutdown);
        handles.push(thread::spawn(move || loop {
            let stream = {
                let guard = match rx_c.lock() {
                    Ok(g) => g,
                    Err(_) => break,
                };
                match guard.recv() {
                    Ok(s) => s,
                    Err(_) => break,
                }
            };
            handle_tcp_conn(stream, &eng_c, &sh_c);
        }));
    }

    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if let Err(TrySendError::Full(mut full_stream)) = tx.try_send(stream) {
                    let _ = full_stream.write_all(b"THROTTLE 100 tcp_queue_saturated\n");
                    let _ = full_stream.flush();
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    drop(tx);
    for h in handles {
        let _ = h.join();
    }
}

fn handle_tcp_conn(stream: TcpStream, engine: &WatchdogEngine, shutdown: &AtomicBool) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(TCP_READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(TCP_WRITE_TIMEOUT));

    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::with_capacity(8 * 1024, stream);
    let mut line = Vec::with_capacity(256);

    while !shutdown.load(Ordering::Acquire) {
        line.clear();
        match read_bounded_tcp_line(&mut reader, &mut line, MAX_TCP_LINE_BYTES) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                engine.record_invalid_input();
                if writer
                    .write_all(b"ERR line exceeds 64KB limit or invalid UTF-8\n")
                    .is_err()
                {
                    break;
                }
                continue;
            }
            Err(_) => break,
        }

        let text = match std::str::from_utf8(&line) {
            Ok(s) => s.trim(),
            Err(_) => {
                engine.record_invalid_input();
                if writer.write_all(b"ERR invalid UTF-8\n").is_err() {
                    break;
                }
                continue;
            }
        };
        if text.is_empty() || text.starts_with('#') {
            continue;
        }
        if text.eq_ignore_ascii_case("PING") {
            if writer.write_all(b"PONG\n").is_err() {
                break;
            }
            continue;
        }
        if text.eq_ignore_ascii_case("QUIT") {
            let _ = writer.write_all(b"BYE\n");
            break;
        }

        match parse_line(text) {
            Ok(pt) => {
                let res = engine.ingest_batch(vec![pt], now_ms());
                let acct = engine.accounting();
                let resp = if res.shed > 0 {
                    format!("SHED {} low_priority_tier_shed\n", res.shed)
                } else if res.quarantined > 0 {
                    format!("SHED {} cardinality_quarantine\n", res.quarantined)
                } else if res.invalid > 0 {
                    let msg = res.errors.first().map(String::as_str).unwrap_or("invalid");
                    format!("ERR {msg}\n")
                } else {
                    format!(
                        "ACK {} {} {} {} {}\n",
                        res.accepted, res.rolled_up, res.deduped, res.side_output, acct.drift
                    )
                };
                if writer.write_all(resp.as_bytes()).is_err() {
                    break;
                }
            }
            Err(e) => {
                engine.record_invalid_input();
                let resp = format!("ERR {e}\n");
                if writer.write_all(resp.as_bytes()).is_err() {
                    break;
                }
            }
        }
    }
}

fn read_bounded_tcp_line(
    reader: &mut BufReader<TcpStream>,
    out: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<usize> {
    loop {
        let avail = reader.fill_buf()?;
        if avail.is_empty() {
            return Ok(out.len());
        }
        if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
            if out.len().saturating_add(pos + 1) > limit {
                reader.consume(pos + 1);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "line too long",
                ));
            }
            out.extend_from_slice(&avail[..=pos]);
            reader.consume(pos + 1);
            return Ok(out.len());
        }
        let take = avail.len();
        if out.len().saturating_add(take) > limit {
            reader.consume(take);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "line too long",
            ));
        }
        out.extend_from_slice(avail);
        reader.consume(take);
    }
}

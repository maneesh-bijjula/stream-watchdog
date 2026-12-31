//! Zero-dependency HTTP/1.1 server with bounded worker pool, keep-alive,
//! chunked request decoding, slowloris deadlines, and graceful shutdown.

use crate::api::route;
use crate::engine::WatchdogEngine;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

const MAX_SSE_CLIENTS: usize = 32;
static ACTIVE_SSE_CLIENTS: AtomicUsize = AtomicUsize::new(0);

const MAX_REQUEST_LINE_BYTES: usize = 8 * 1024;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_KEEP_ALIVE_REQS: usize = 256;
const READ_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: &'static str,
    pub content_type: &'static str,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn json(status: u16, reason: &'static str, body: String) -> Self {
        Self {
            status,
            reason,
            content_type: "application/json; charset=utf-8",
            body: body.into_bytes(),
        }
    }

    pub fn text(
        status: u16,
        reason: &'static str,
        content_type: &'static str,
        body: String,
    ) -> Self {
        Self {
            status,
            reason,
            content_type,
            body: body.into_bytes(),
        }
    }

    pub fn error(status: u16, reason: &'static str, message: &str) -> Self {
        let mut out = String::from("{\"error\":");
        crate::core::json::push_escaped_str(&mut out, message);
        out.push('}');
        Self::json(status, reason, out)
    }
}

pub fn serve(listener: TcpListener, engine: Arc<WatchdogEngine>, shutdown: Arc<AtomicBool>) {
    let _ = listener.set_nonblocking(true);
    let workers = engine.config.worker_threads.max(1);
    let (tx, rx) = mpsc::sync_channel::<TcpStream>(workers.saturating_mul(64));
    let rx = Arc::new(Mutex::new(rx));

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let rx_clone = Arc::clone(&rx);
        let eng_clone = Arc::clone(&engine);
        let sh_clone = Arc::clone(&shutdown);
        handles.push(thread::spawn(move || loop {
            let stream = {
                let guard = match rx_clone.lock() {
                    Ok(g) => g,
                    Err(_) => break,
                };
                match guard.recv() {
                    Ok(s) => s,
                    Err(_) => break,
                }
            };
            handle_connection(stream, &eng_clone, &sh_clone);
        }));
    }

    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if let Err(TrySendError::Full(mut full_stream)) = tx.try_send(stream) {
                    engine.record_http_request(true);
                    let resp =
                        HttpResponse::error(503, "Service Unavailable", "worker queue saturated");
                    let _ = write_response(&mut full_stream, &resp, true, false);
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

fn handle_connection(stream: TcpStream, engine: &Arc<WatchdogEngine>, shutdown: &Arc<AtomicBool>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));

    let write_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::with_capacity(8 * 1024, stream);
    let mut writer = write_stream;

    for _ in 0..MAX_KEEP_ALIVE_REQS {
        let (req, close_after) = match read_request(&mut reader, engine.config.max_body_bytes) {
            Ok(Some(pair)) => pair,
            Ok(None) => break,
            Err((status, reason, msg)) => {
                engine.record_http_request(true);
                let resp = HttpResponse::error(status, reason, &msg);
                let _ = write_response(&mut writer, &resp, true, false);
                break;
            }
        };

        if req.method == "GET" && req.path == "/v1/events" {
            engine.record_http_request(false);
            if ACTIVE_SSE_CLIENTS.load(Ordering::Relaxed) >= MAX_SSE_CLIENTS {
                let resp =
                    HttpResponse::error(503, "Service Unavailable", "max SSE subscribers reached");
                let _ = write_response(&mut writer, &resp, true, false);
            } else {
                // Spawn off the worker pool so long-lived SSE tabs cannot starve ingest requests.
                if let Ok(mut sse_writer) = writer.try_clone() {
                    let sse_eng = Arc::clone(engine);
                    let sse_sh = Arc::clone(shutdown);
                    ACTIVE_SSE_CLIENTS.fetch_add(1, Ordering::Relaxed);
                    thread::spawn(move || {
                        stream_sse(&mut sse_writer, &sse_eng, &sse_sh);
                        ACTIVE_SSE_CLIENTS.fetch_sub(1, Ordering::Relaxed);
                    });
                }
            }
            break;
        }

        let is_head = req.method == "HEAD";
        let resp = if req.method == "OPTIONS" {
            HttpResponse {
                status: 204,
                reason: "No Content",
                content_type: "text/plain",
                body: Vec::new(),
            }
        } else if is_head {
            let mut get_req = req.clone();
            get_req.method = "GET".to_string();
            route(&get_req, engine)
        } else {
            route(&req, engine)
        };
        engine.record_http_request(resp.status >= 400);

        if write_response(&mut writer, &resp, close_after, is_head).is_err() || close_after {
            break;
        }
    }
}

fn stream_sse(writer: &mut TcpStream, engine: &WatchdogEngine, shutdown: &AtomicBool) {
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\nX-Accel-Buffering: no\r\n\r\n";
    if writer.write_all(head.as_bytes()).is_ok() {
        let _ = writer.flush();
        while !shutdown.load(Ordering::Acquire) {
            let payload = crate::api::render_sse_snapshot(engine);
            let frame = format!("event: telemetry\ndata: {payload}\n\n");
            if writer.write_all(frame.as_bytes()).is_err() || writer.flush().is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(1_000));
        }
    }
}

type HttpError = (u16, &'static str, String);
type ParsedRequest = Option<(HttpRequest, bool)>;

fn read_request(
    reader: &mut BufReader<TcpStream>,
    max_body_bytes: usize,
) -> Result<ParsedRequest, HttpError> {
    let req_line = match read_bounded_line(reader, MAX_REQUEST_LINE_BYTES) {
        Ok(Some(line)) => line,
        Ok(None) => return Ok(None),
        Err(e) => return Err(classify_header_err(e)),
    };

    let req_line = req_line.trim_end_matches(&['\r', '\n'][..]);
    if req_line.is_empty() {
        return Ok(None);
    }

    let mut parts = req_line.split_ascii_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| (400, "Bad Request", "missing HTTP method".to_string()))?
        .to_ascii_uppercase();
    let target = parts
        .next()
        .ok_or_else(|| (400, "Bad Request", "missing request target".to_string()))?;
    let version = parts
        .next()
        .ok_or_else(|| (400, "Bad Request", "missing HTTP version".to_string()))?;
    if !matches!(version, "HTTP/1.1" | "HTTP/1.0") {
        return Err((
            505,
            "HTTP Version Not Supported",
            format!("unsupported version {version}"),
        ));
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let path = percent_decode(raw_path);
    let query = decode_query(raw_query);

    let mut headers = HashMap::new();
    let mut header_bytes = 0usize;
    loop {
        if headers.len() >= MAX_HEADERS {
            return Err((
                431,
                "Request Header Fields Too Large",
                "too many headers".to_string(),
            ));
        }
        let line = match read_bounded_line(reader, MAX_HEADER_BYTES) {
            Ok(Some(l)) => l,
            Ok(None) => return Err((400, "Bad Request", "unexpected EOF in headers".to_string())),
            Err(e) => return Err(classify_header_err(e)),
        };
        header_bytes += line.len();
        if header_bytes > MAX_HEADER_BYTES {
            return Err((
                431,
                "Request Header Fields Too Large",
                "headers exceed limit".to_string(),
            ));
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        let (name, val) = trimmed
            .split_once(':')
            .ok_or_else(|| (400, "Bad Request", "malformed header line".to_string()))?;
        headers.insert(name.trim().to_ascii_lowercase(), val.trim().to_string());
    }

    let close_after = match headers.get("connection").map(|s| s.to_ascii_lowercase()) {
        Some(v) if v.contains("close") => true,
        Some(v) if v.contains("keep-alive") => false,
        _ => version == "HTTP/1.0",
    };

    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

    let body = if is_chunked {
        read_chunked_body(reader, max_body_bytes)?
    } else if let Some(cl_raw) = headers.get("content-length") {
        let len = cl_raw
            .parse::<usize>()
            .map_err(|_| (400, "Bad Request", "invalid Content-Length".to_string()))?;
        if len > max_body_bytes {
            return Err((
                413,
                "Payload Too Large",
                format!("body length {len} exceeds max {max_body_bytes}"),
            ));
        }
        let mut buf = vec![0u8; len];
        reader
            .read_exact(&mut buf)
            .map_err(|_| (400, "Bad Request", "truncated request body".to_string()))?;
        buf
    } else {
        Vec::new()
    };

    Ok(Some((
        HttpRequest {
            method,
            path,
            query,
            headers,
            body,
        },
        close_after,
    )))
}

fn read_chunked_body(
    reader: &mut BufReader<TcpStream>,
    max_body_bytes: usize,
) -> Result<Vec<u8>, (u16, &'static str, String)> {
    let mut out = Vec::new();
    loop {
        let size_line = match read_bounded_line(reader, 1024) {
            Ok(Some(l)) => l,
            Ok(None) => {
                return Err((
                    400,
                    "Bad Request",
                    "unexpected EOF in chunk size".to_string(),
                ))
            }
            Err(e) => return Err(classify_header_err(e)),
        };
        let hex = size_line
            .trim_end_matches(&['\r', '\n'][..])
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(hex, 16)
            .map_err(|_| (400, "Bad Request", "invalid chunk size".to_string()))?;
        if size == 0 {
            // Drain trailing CRLF / trailer headers up to empty line.
            loop {
                match read_bounded_line(reader, 1024) {
                    Ok(Some(t)) if t.trim_end_matches(&['\r', '\n'][..]).is_empty() => break,
                    Ok(Some(_)) => continue,
                    _ => break,
                }
            }
            return Ok(out);
        }
        if out.len().saturating_add(size) > max_body_bytes {
            return Err((
                413,
                "Payload Too Large",
                format!("chunked body exceeds max {max_body_bytes}"),
            ));
        }
        let start = out.len();
        out.resize(start + size, 0);
        reader
            .read_exact(&mut out[start..start + size])
            .map_err(|_| (400, "Bad Request", "truncated chunk data".to_string()))?;
        let mut crlf = [0u8; 2];
        reader
            .read_exact(&mut crlf)
            .map_err(|_| (400, "Bad Request", "missing CRLF after chunk".to_string()))?;
        if crlf != *b"\r\n" {
            return Err((400, "Bad Request", "invalid chunk terminator".to_string()));
        }
    }
}

fn read_bounded_line(
    reader: &mut BufReader<TcpStream>,
    limit: usize,
) -> std::io::Result<Option<String>> {
    let mut buf = Vec::with_capacity(128);
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(pos + 1) > limit {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "header line exceeds limit",
                ));
            }
            buf.extend_from_slice(&available[..=pos]);
            reader.consume(pos + 1);
            break;
        } else {
            let take = available.len();
            if buf.len().saturating_add(take) > limit {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "header line exceeds limit",
                ));
            }
            buf.extend_from_slice(available);
            reader.consume(take);
        }
    }
    let s = String::from_utf8(buf)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "non-UTF8 header"))?;
    Ok(Some(s))
}

fn classify_header_err(e: std::io::Error) -> (u16, &'static str, String) {
    match e.kind() {
        std::io::ErrorKind::InvalidData => (431, "Request Header Fields Too Large", e.to_string()),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
            (408, "Request Timeout", "request timed out".to_string())
        }
        _ => (400, "Bad Request", e.to_string()),
    }
}

fn write_response(
    writer: &mut TcpStream,
    resp: &HttpResponse,
    close: bool,
    suppress_body: bool,
) -> std::io::Result<()> {
    let conn = if close { "close" } else { "keep-alive" };
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: {}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Content-Type\r\nAccess-Control-Allow-Methods: GET, HEAD, POST, OPTIONS\r\nX-Content-Type-Options: nosniff\r\n\r\n",
        resp.status,
        resp.reason,
        resp.content_type,
        resp.body.len(),
        conn
    );
    writer.write_all(head.as_bytes())?;
    if !suppress_body && !resp.body.is_empty() {
        writer.write_all(&resp.body)?;
    }
    writer.flush()
}

pub fn decode_query(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
                if let Some(val) = hex.and_then(|s| u8::from_str_radix(s, 16).ok()) {
                    out.push(val);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

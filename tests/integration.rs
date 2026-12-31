use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use stream_watchdog::core::config::{Config, LatePolicy};
use stream_watchdog::core::json::parse as parse_json;
use stream_watchdog::engine::{now_ms, WatchdogEngine};
use stream_watchdog::ingest::http::serve;

struct TestServer {
    addr: String,
    engine: Arc<WatchdogEngine>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TestServer {
    fn start(cfg: Config) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let addr = listener.local_addr().unwrap().to_string();
        let engine = WatchdogEngine::new(cfg);
        let shutdown = Arc::new(AtomicBool::new(false));
        let eng_c = Arc::clone(&engine);
        let sh_c = Arc::clone(&shutdown);
        let handle = thread::spawn(move || serve(listener, eng_c, sh_c));
        Self {
            addr,
            engine,
            shutdown,
            handle: Some(handle),
        }
    }

    fn request(&self, raw: &str) -> (u16, String) {
        let mut s = TcpStream::connect(&self.addr).expect("connect test server");
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        s.write_all(raw.as_bytes()).expect("write request");
        let mut resp = String::new();
        s.read_to_string(&mut resp).expect("read response");
        let (head, body) = resp.split_once("\r\n\r\n").expect("http framing");
        let status = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .expect("status code");
        (status, body.to_string())
    }

    fn post(&self, path: &str, content_type: &str, body: &str) -> (u16, String) {
        let req = format!(
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.addr,
            body.len()
        );
        self.request(&req)
    }

    fn get(&self, path: &str) -> (u16, String) {
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            self.addr
        );
        self.request(&req)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn end_to_end_ingest_dedup_late_side_output_and_xray() {
    let cfg = Config {
        allowed_lateness_ms: 2_000,
        window_ms: 5_000,
        grace_ms: 3_000,
        chunk_capacity: 8,
        late_policy: LatePolicy::SideOutput,
        ..Config::default()
    };
    let srv = TestServer::start(cfg);
    let base = now_ms() - 20_000;

    // 1. JSON ingest including one duplicate timestamp and one future-skew sample.
    let mut points = Vec::new();
    for i in 0..8i64 {
        let ts = base + i * 1_000;
        let v = if i % 2 == 0 { 10.0 } else { 10.5 };
        points.push(format!(
            r#"{{"metric":"api.latency","labels":{{"env":"prod","partition":"p0"}},"value":{v},"ts_ms":{ts}}}"#
        ));
    }
    // Duplicate of i=0.
    points.push(format!(
        r#"{{"metric":"api.latency","labels":{{"partition":"p0","env":"prod"}},"value":99.0,"ts_ms":{base}}}"#
    ));
    // Future skew beyond 60s.
    let future = now_ms() + 180_000;
    points.push(format!(
        r#"{{"metric":"api.latency","labels":{{"env":"prod","partition":"p0"}},"value":1.0,"ts_ms":{future}}}"#
    ));
    let payload = format!("{{\"points\":[{}]}}", points.join(","));
    let (status, body) = srv.post("/v1/ingest/points", "application/json", &payload);
    assert_eq!(status, 202, "body={body}");
    let v = parse_json(&body).unwrap();
    assert_eq!(v.as_object().unwrap()["accepted"].as_i64(), Some(8));
    assert_eq!(v.as_object().unwrap()["deduped"].as_i64(), Some(1));
    assert_eq!(v.as_object().unwrap()["invalid"].as_i64(), Some(1));

    // 2. Late event past grace goes to side_output.
    let very_late = base - 10_000;
    let line = format!("api.latency,env=prod,partition=p0 77.5 {very_late}\n");
    let (status, body) = srv.post("/v1/ingest/line", "text/plain", &line);
    assert_eq!(status, 202, "body={body}");
    let v = parse_json(&body).unwrap();
    assert_eq!(v.as_object().unwrap()["side_output"].as_i64(), Some(1));

    // 3. Verify chunk sealed and X-Ray reports bit-exact 0 ULP round-trip.
    let (status, chunks_body) = srv.get("/v1/chunks");
    assert_eq!(status, 200);
    let chunks_json = parse_json(&chunks_body).unwrap();
    let chunk_id = chunks_json.as_object().unwrap()["chunks"]
        .as_array()
        .unwrap()[0]
        .as_object()
        .unwrap()["chunk_id"]
        .as_i64()
        .unwrap();

    let (status, xray_body) = srv.get(&format!("/v1/chunks/{chunk_id}/xray"));
    assert_eq!(status, 200, "body={xray_body}");
    let xray = parse_json(&xray_body).unwrap();
    let xo = xray.as_object().unwrap();
    assert_eq!(xo["round_trip_exact"].as_bool(), Some(true));
    assert_eq!(xo["max_ulp_diff"].as_i64(), Some(0));
    assert_eq!(xo["samples"].as_array().unwrap().len(), 8);

    // 4. Range query downsampling.
    let q = format!(
        "/v1/query/range?series=api.latency%7Benv%3D%22prod%22%2Cpartition%3D%22p0%22%7D&start_ms={}&end_ms={}&step_ms=4000&agg=avg",
        base,
        base + 8_000
    );
    let (status, range_body) = srv.get(&q);
    assert_eq!(status, 200, "body={range_body}");
    let rj = parse_json(&range_body).unwrap();
    assert_eq!(
        rj.as_object().unwrap()["raw_points_decoded"].as_i64(),
        Some(8)
    );
    assert!(rj.as_object().unwrap()["points"].as_array().unwrap().len() >= 2);

    // 5. Conservation invariant drift == 0.
    let (status, acct_body) = srv.get("/v1/accounting");
    assert_eq!(status, 200);
    let acct = parse_json(&acct_body).unwrap();
    assert_eq!(acct.as_object().unwrap()["drift"].as_i64(), Some(0));
    assert_eq!(acct.as_object().unwrap()["ingested"].as_i64(), Some(11));

    // 6. Prometheus metrics endpoint.
    let (status, prom) = srv.get("/metrics");
    assert_eq!(status, 200);
    assert!(prom.contains("watchdog_accounting_drift 0\n"));
    assert!(prom.contains("watchdog_samples_total{outcome=\"accepted\"} 8\n"));
    assert!(prom.contains("watchdog_samples_total{outcome=\"side_output\"} 1\n"));
}

#[test]
fn drop_and_count_policy_and_chunked_transfer_and_size_limits() {
    let cfg = Config {
        allowed_lateness_ms: 1_000,
        grace_ms: 1_000,
        max_body_bytes: 256,
        late_policy: LatePolicy::DropAndCount,
        ..Config::default()
    };
    let srv = TestServer::start(cfg);
    let base = now_ms() - 10_000;

    // Chunked transfer encoding.
    let cbody = format!("cpu.util,host=a 55.0 {base}\n");
    let raw = format!(
        "POST /v1/ingest/line HTTP/1.1\r\nHost: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        srv.addr,
        cbody.len(),
        cbody
    );
    let (status, resp) = srv.request(&raw);
    assert_eq!(status, 202, "resp={resp}");

    // Late event dropped under DropAndCount.
    let late = base - 5_000;
    let (status, resp) = srv.post(
        "/v1/ingest/line",
        "text/plain",
        &format!("cpu.util,host=a 12.0 {late}\n"),
    );
    assert_eq!(status, 202);
    let v = parse_json(&resp).unwrap();
    assert_eq!(v.as_object().unwrap()["late_dropped"].as_i64(), Some(1));
    assert_eq!(v.as_object().unwrap()["side_output"].as_i64(), Some(0));

    // Oversized body returns 413.
    let big = "a".repeat(512);
    let (status, _) = srv.post("/v1/ingest/line", "text/plain", &big);
    assert_eq!(status, 413);

    // Invalid JSON returns 400 and still preserves drift == 0.
    let (status, _) = srv.post("/v1/ingest/points", "application/json", "{bad json");
    assert_eq!(status, 400);
    assert_eq!(srv.engine.accounting().drift, 0);
}

#[test]
fn concurrent_writers_maintain_zero_drift() {
    let srv = TestServer::start(Config {
        chunk_capacity: 16,
        ..Config::default()
    });
    let base = now_ms() - 30_000;
    let addr = srv.addr.clone();
    let mut threads = Vec::new();
    for t in 0..6i64 {
        let addr_c = addr.clone();
        threads.push(thread::spawn(move || {
            for b in 0..10i64 {
                let mut body = String::new();
                for i in 0..10i64 {
                    let ts = base + b * 1_000 + i * 50 + t;
                    body.push_str(&format!(
                        "concurrent.val,worker=w{t},partition=p{} {} {ts}\n",
                        t % 2,
                        (i as f64) * 1.5
                    ));
                }
                let mut s = TcpStream::connect(&addr_c).unwrap();
                let req = format!(
                    "POST /v1/ingest/line HTTP/1.1\r\nHost: {addr_c}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(req.as_bytes()).unwrap();
                let mut buf = String::new();
                s.read_to_string(&mut buf).unwrap();
                assert!(buf.starts_with("HTTP/1.1 202"), "bad resp: {buf}");
            }
        }));
    }
    for th in threads {
        th.join().unwrap();
    }
    srv.engine.flush_all();
    let acct = srv.engine.accounting();
    assert_eq!(acct.ingested, 600);
    assert_eq!(acct.drift, 0);
}

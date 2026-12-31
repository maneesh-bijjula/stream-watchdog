use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use stream_watchdog::core::config::{Config, FsyncPolicy, LatePolicy};
use stream_watchdog::core::hash::canonicalize_series;
use stream_watchdog::core::json::parse as parse_json;
use stream_watchdog::core::line::RawPoint;
use stream_watchdog::engine::{now_ms, WatchdogEngine};
use stream_watchdog::gorilla::codec::{encode_chunk, Sample};
use stream_watchdog::gorilla::series_buffer::SealedChunkRecord;
use stream_watchdog::ingest::http::serve;
use stream_watchdog::ingest::tcp::serve_tcp;
use stream_watchdog::storage::segment::{query_segment, write_segment};
use stream_watchdog::storage::wal::Wal;

fn unique_temp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("stream-watchdog-{prefix}-{nanos}"));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn wal_recovers_around_mid_file_bit_flip_and_truncates_torn_tail() {
    let dir = unique_temp_dir("wal-fault");
    let wal_path = dir.join("active.wal");

    {
        let (mut wal, _, _) = Wal::open_and_recover(&wal_path, FsyncPolicy::Always).unwrap();
        wal.append(1, b"cpu,host=a 10.0 1000").unwrap();
        wal.append(1, b"cpu,host=b 20.0 2000").unwrap();
        wal.append(1, b"cpu,host=c 30.0 3000").unwrap();
    }

    // Corrupt a payload byte inside frame 2 (header=14, frame1=14+20=34, frame2 payload starts at 48).
    let mut bytes = fs::read(&wal_path).unwrap();
    let frame2_payload_pos = 14 + 20 + 14 + 2;
    bytes[frame2_payload_pos] ^= 0xAA;
    // Append a torn partial header/payload tail (10 bytes).
    bytes.extend_from_slice(b"WDWL\x01\x01\x40\x00\x00\x00");
    fs::write(&wal_path, &bytes).unwrap();

    let (_, recovered, stats) = Wal::open_and_recover(&wal_path, FsyncPolicy::Always).unwrap();
    assert_eq!(
        stats.corrupt_frames, 1,
        "expected 1 corrupt frame quarantined"
    );
    assert_eq!(
        stats.truncated_tail_bytes, 10,
        "expected 10 torn tail bytes truncated"
    );
    assert_eq!(recovered.len(), 2, "expected frames 1 and 3 recovered");
    assert_eq!(recovered[0].payload, b"cpu,host=a 10.0 1000");
    assert_eq!(recovered[1].payload, b"cpu,host=c 30.0 3000");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn segment_isolates_corrupt_chunk_and_falls_back_on_torn_manifest() {
    let dir = unique_temp_dir("seg-fault");
    let base = 1_767_139_200_000i64;
    let s1_samples: Vec<Sample> = (0..16)
        .map(|i| Sample {
            ts_ms: base + i * 1_000,
            value: 10.0 + (i as f64) * 0.5,
        })
        .collect();
    let s2_samples: Vec<Sample> = (0..16)
        .map(|i| Sample {
            ts_ms: base + i * 1_000,
            value: 99.0,
        })
        .collect();

    let c1 = encode_chunk(&s1_samples, None).unwrap();
    let c2 = encode_chunk(&s2_samples, None).unwrap();
    let sid1 = canonicalize_series("m.one", &BTreeMap::new()).unwrap();
    let sid2 = canonicalize_series("m.two", &BTreeMap::new()).unwrap();

    let (seg_dir, _) = write_segment(
        &dir,
        1,
        &[
            SealedChunkRecord {
                chunk_id: 1,
                series_id: sid1.id,
                series_key: sid1.key.clone(),
                metric: sid1.metric.clone(),
                chunk: c1,
            },
            SealedChunkRecord {
                chunk_id: 2,
                series_id: sid2.id,
                series_key: sid2.key.clone(),
                metric: sid2.metric.clone(),
                chunk: c2,
            },
        ],
    )
    .unwrap();

    // Flip a byte inside chunk 1's payload (after 16-byte block header).
    let chunks_path = seg_dir.join("chunks.bin");
    let mut raw_chunks = fs::read(&chunks_path).unwrap();
    raw_chunks[18] ^= 0xFF;
    fs::write(&chunks_path, &raw_chunks).unwrap();

    // Corrupt primary manifest.json so reader must fall back to manifest.json.bak.
    fs::write(seg_dir.join("manifest.json"), b"{torn-json").unwrap();

    let q1 = query_segment(&seg_dir, sid1.id, base, base + 20_000).unwrap();
    assert!(
        q1.used_backup_manifest,
        "should fall back to backup manifest"
    );
    assert_eq!(
        q1.corrupt_chunks_isolated, 1,
        "bad chunk should be isolated"
    );
    assert!(q1.samples.is_empty());

    let q2 = query_segment(&seg_dir, sid2.id, base, base + 20_000).unwrap();
    assert!(q2.used_backup_manifest);
    assert_eq!(q2.corrupt_chunks_isolated, 0);
    assert_eq!(q2.samples.len(), 16, "sibling healthy series must survive");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tcp_wire_protocol_and_cardinality_rollup_end_to_end() {
    let cfg = Config {
        metric_series_budget: 20,
        tenant_series_budget: 100,
        auto_enforce_rollup: true,
        late_policy: LatePolicy::RetractAndEmit,
        ..Config::default()
    };
    let engine = WatchdogEngine::new(cfg);
    let shutdown = Arc::new(AtomicBool::new(false));

    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap().to_string();
    let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_listener.local_addr().unwrap().to_string();

    let t_eng = Arc::clone(&engine);
    let t_sh = Arc::clone(&shutdown);
    let t_handle = thread::spawn(move || serve_tcp(tcp_listener, t_eng, t_sh));

    let h_eng = Arc::clone(&engine);
    let h_sh = Arc::clone(&shutdown);
    let h_handle = thread::spawn(move || serve(http_listener, h_eng, h_sh));

    let now = now_ms() - 5_000;
    let mut stream = TcpStream::connect(&tcp_addr).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut reader = BufReader::new(stream.try_clone().unwrap());

    stream.write_all(b"PING\n").unwrap();
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "PONG");

    let mut saw_ack = 0usize;
    for i in 0..35usize {
        line.clear();
        let msg = format!(
            "orders.latency,tenant=t1,tier=standard,user_id=u{i},region=us-west,partition=p0 25.0 {}\n",
            now + i as i64 * 10
        );
        stream.write_all(msg.as_bytes()).unwrap();
        reader.read_line(&mut line).unwrap();
        if line.starts_with("ACK ") {
            saw_ack += 1;
        }
    }
    assert_eq!(saw_ack, 35);
    stream.write_all(b"QUIT\n").unwrap();

    // Verify marginal attribution diagnosed user_id and Prometheus YAML exports it.
    let mut hstream = TcpStream::connect(&http_addr).unwrap();
    hstream
        .write_all(
            format!(
                "GET /v1/watchdog/recommendations/prometheus HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let mut yaml_resp = String::new();
    hstream.read_to_string(&mut yaml_resp).unwrap();
    assert!(
        yaml_resp.contains("target_label: user_id"),
        "expected user_id relabel recommendation, got:\n{yaml_resp}"
    );

    let mut hstream2 = TcpStream::connect(&http_addr).unwrap();
    hstream2
        .write_all(
            format!(
                "GET /v1/accounting HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let mut acct_resp = String::new();
    hstream2.read_to_string(&mut acct_resp).unwrap();
    let body = acct_resp.split_once("\r\n\r\n").unwrap().1;
    let parsed = parse_json(body).unwrap();
    assert_eq!(parsed.as_object().unwrap()["drift"].as_i64(), Some(0));
    assert!(
        parsed.as_object().unwrap()["rolled_up"].as_i64().unwrap() > 0
            || parsed.as_object().unwrap()["quarantined"].as_i64().unwrap() > 0,
        "expected rollup or quarantine to activate past budget, body={body}"
    );

    shutdown.store(true, Ordering::Release);
    let _ = t_handle.join();
    let _ = h_handle.join();
}

#[test]
fn engine_handles_poison_clock_and_data_dir_segment_flush() {
    let dir = unique_temp_dir("eng-seg");
    let cfg = Config {
        data_dir: Some(dir.to_string_lossy().to_string()),
        wal_fsync: FsyncPolicy::Interval,
        chunk_capacity: 4,
        allowed_lateness_ms: 2_000,
        poison_clock_threshold_ms: 15_000,
        ..Config::default()
    };
    let engine = WatchdogEngine::new(cfg);
    let now = now_ms() - 40_000;
    let mut batch = Vec::new();
    for i in 0..8i64 {
        for host in ["h1", "h2", "h3"] {
            let mut l = BTreeMap::new();
            l.insert("partition".into(), host.into());
            batch.push(RawPoint {
                metric: "sys.load".into(),
                labels: l,
                value: 1.5 + i as f64 * 0.25,
                ts_ms: Some(now + i * 1_000),
                partition: Some(host.into()),
            });
        }
        let mut lp = BTreeMap::new();
        lp.insert("partition".into(), "poison".into());
        batch.push(RawPoint {
            metric: "sys.load".into(),
            labels: lp,
            value: 9.0,
            ts_ms: Some(now + 35_000 + i * 100),
            partition: Some("poison".into()),
        });
    }
    engine.ingest_batch(batch, now + 8_000);
    let wm = engine.watermarks();
    assert_eq!(wm.poison_quarantined_count, 1);
    assert!(wm.global_watermark_ms.unwrap() < now + 10_000);

    let seg = engine.flush_segment().unwrap().expect("expected segment");
    assert!(seg.chunk_count >= 4);
    assert_eq!(engine.accounting().drift, 0);

    let _ = fs::remove_dir_all(&dir);
}

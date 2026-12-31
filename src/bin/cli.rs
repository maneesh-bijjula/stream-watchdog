#![forbid(unsafe_code)]
//! `watchdog-cli`: Gorilla vs Chimp verification, compression race benchmarks, and health probe.

use std::env;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};
use stream_watchdog::gorilla::chimp::{decode_chimp, encode_chimp};
use stream_watchdog::gorilla::codec::{
    decode_chunk, encode_chunk, encode_size_only, inspect_chunk_xray, Sample,
};

fn main() {
    let args: Vec<String> = env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("help");
    match cmd {
        "verify-codec" => run_verify_codec(),
        "bench-codec" => run_bench_codec(),
        "health" => {
            let addr = args
                .windows(2)
                .find(|w| w[0] == "--addr")
                .map(|w| w[1].as_str())
                .unwrap_or("http://127.0.0.1:8080");
            run_health(addr);
        }
        _ => {
            eprintln!(
                "usage: watchdog-cli <verify-codec|bench-codec|health --addr http://host:port>"
            );
            std::process::exit(1);
        }
    }
}

fn run_verify_codec() {
    let base = 1_767_139_200_000i64;
    let mut samples = Vec::with_capacity(512);
    for i in 0..512i64 {
        let v = match i {
            0 => 0.0,
            1 => -0.0,
            2 => f64::from_bits(1),
            3 => f64::MAX,
            4 => f64::MIN,
            5 => f64::MIN_POSITIVE,
            _ if i % 5 == 0 => 42.5 + ((i % 7) as f64) * 0.25,
            _ => 42.5,
        };
        samples.push(Sample {
            ts_ms: base + i * 1_000 + if i % 13 == 0 { 17 } else { 0 },
            value: v,
        });
    }
    let chunk = encode_chunk(&samples, None).expect("gorilla encode failed");
    let decoded = decode_chunk(&chunk).expect("gorilla decode failed");
    let chimp = encode_chimp(&samples).expect("chimp encode failed");
    let chimp_dec = decode_chimp(&chimp).expect("chimp decode failed");
    for ((a, b), c) in samples.iter().zip(decoded.iter()).zip(chimp_dec.iter()) {
        assert_eq!(a.ts_ms, b.ts_ms, "gorilla ts mismatch");
        assert_eq!(a.value.to_bits(), b.value.to_bits(), "gorilla bit mismatch");
        assert_eq!(a.ts_ms, c.ts_ms, "chimp ts mismatch");
        assert_eq!(a.value.to_bits(), c.value.to_bits(), "chimp bit mismatch");
    }
    let xray = inspect_chunk_xray(&chunk).expect("xray failed");
    assert!(xray.round_trip_exact, "round trip not exact");
    assert_eq!(xray.max_ulp_diff, 0, "non-zero ULP diff");
    println!(
        "OK verify-codec: samples={} gorilla={}B ({:.3} B/s) chimp={}B ({:.3} B/s) winner={} raw={}B crc32c={:08x} ulp_diff=0",
        chunk.sample_count,
        chunk.compressed_bytes(),
        chunk.bytes_per_sample(),
        chimp.payload.len(),
        chimp.payload.len() as f64 / samples.len() as f64,
        chunk.codec_winner(),
        chunk.raw_bytes,
        chunk.crc32c
    );
}

fn run_bench_codec() {
    let base = 1_767_139_200_000i64;
    let n = 100_000usize;
    let steady: Vec<Sample> = (0..n)
        .map(|i| Sample {
            ts_ms: base + (i as i64) * 1_000,
            value: if i % 8 == 0 { 42.5 } else { 42.0 },
        })
        .collect();
    let noisy: Vec<Sample> = (0..n)
        .map(|i| Sample {
            ts_ms: base + (i as i64) * 1_000 + ((i as i64 * 17) % 19 - 9),
            value: 100.0 + ((i as f64) * 0.013).sin() * std::f64::consts::PI,
        })
        .collect();
    let mut ooo = steady.clone();
    for i in (0..ooo.len()).step_by(2) {
        if i + 1 < ooo.len() {
            ooo.swap(i, i + 1);
        }
    }

    for (name, data) in [
        ("steady_gauge", &steady),
        ("interleaved_ooo", &ooo),
        ("noisy_jitter", &noisy),
    ] {
        let t0 = Instant::now();
        let chunk = encode_chunk(data, Some(encode_size_only(data))).expect("gorilla encode");
        let g_enc_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        let t1 = Instant::now();
        let dec = decode_chunk(&chunk).expect("gorilla decode");
        let g_dec_ms = t1.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(dec.len(), data.len());

        let t2 = Instant::now();
        let chimp = encode_chimp(data).expect("chimp encode");
        let c_enc_ms = t2.elapsed().as_secs_f64() * 1_000.0;
        let t3 = Instant::now();
        let c_dec = decode_chimp(&chimp).expect("chimp decode");
        let c_dec_ms = t3.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(c_dec.len(), data.len());

        println!(
            "{name}: n={n} raw={}B delta={}B gorilla={}B ({:.3}B/s, enc={:.2}ms, dec={:.2}ms) chimp={}B ({:.3}B/s, enc={:.2}ms, dec={:.2}ms) winner={}",
            chunk.raw_bytes,
            chunk.delta_only_bytes,
            chunk.compressed_bytes(),
            chunk.bytes_per_sample(),
            g_enc_ms,
            g_dec_ms,
            chimp.payload.len(),
            chimp.payload.len() as f64 / n as f64,
            c_enc_ms,
            c_dec_ms,
            chunk.codec_winner(),
        );
    }
}

fn run_health(url: &str) {
    let stripped = url.strip_prefix("http://").unwrap_or(url);
    let (host_port, path) = match stripped.split_once('/') {
        Some((hp, p)) => (hp, format!("/{p}")),
        None => (stripped, "/healthz".to_string()),
    };
    let mut stream = match TcpStream::connect(host_port) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("health connect error ({host_port}): {e}");
            std::process::exit(1);
        }
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        std::process::exit(1);
    }
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    if resp.starts_with("HTTP/1.1 200") || resp.starts_with("HTTP/1.0 200") {
        println!("healthy");
    } else {
        eprintln!(
            "unhealthy response: {}",
            resp.lines().next().unwrap_or("empty")
        );
        std::process::exit(1);
    }
}

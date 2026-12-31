#![forbid(unsafe_code)]

use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use stream_watchdog::core::config::Config;
use stream_watchdog::engine::WatchdogEngine;
use stream_watchdog::ingest::http::serve;
use stream_watchdog::ingest::tcp::serve_tcp;

fn main() {
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config error: {e}");
            std::process::exit(1);
        }
    };

    let addr = cfg.http_addr.clone();
    let tcp_addr = cfg.tcp_addr.clone();
    let demo_mode = cfg.demo_mode;
    let engine = WatchdogEngine::new(cfg);
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("failed to bind HTTP {addr}: {e}");
            std::process::exit(1);
        }
    };
    let shutdown = Arc::new(AtomicBool::new(false));

    if let Some(taddr) = tcp_addr {
        match TcpListener::bind(&taddr) {
            Ok(tl) => {
                let tcp_eng = Arc::clone(&engine);
                let tcp_sh = Arc::clone(&shutdown);
                thread::spawn(move || serve_tcp(tl, tcp_eng, tcp_sh));
                eprintln!("stream-watchdog raw TCP listener on tcp://{taddr}");
            }
            Err(e) => {
                eprintln!("failed to bind TCP {taddr}: {e}");
                std::process::exit(1);
            }
        }
    }

    if demo_mode {
        // Seed evenly spaced historical ticks so Gorilla & Chimp seal rich 64-sample chunks
        // with realistic retry counts and live revisioned window updates.
        let seed_now = stream_watchdog::engine::now_ms();
        for tick in 0..160u64 {
            let ts = seed_now - ((160 - tick) as i64 * 1_000);
            engine.emit_demo_tick_at(tick, ts);
        }
        // Populate every console view immediately: cardinality attribution, noisy tenant,
        // idle straggler, and finally poison future-clock (kept fresh so it glows amber!).
        let _ = stream_watchdog::replay::inject_scenario_live(
            &engine,
            "combinatorial-cardinality-bomb",
        );
        let _ = stream_watchdog::replay::inject_scenario_live(&engine, "noisy-tenant-storm");
        let _ = stream_watchdog::replay::inject_scenario_live(&engine, "straggler-partition");
        let _ = stream_watchdog::replay::inject_scenario_live(&engine, "ntp-poison-clock");
        let demo_engine = Arc::clone(&engine);
        let demo_shutdown = Arc::clone(&shutdown);
        thread::spawn(move || {
            let mut tick = 160u64;
            while !demo_shutdown.load(Ordering::Acquire) {
                demo_engine.emit_demo_tick(tick);
                tick += 1;
                thread::sleep(Duration::from_millis(1_000));
            }
        });
    }

    eprintln!(
        "stream-watchdog v{} listening on http://{addr} (demo_mode={demo_mode})",
        env!("CARGO_PKG_VERSION")
    );
    serve(listener, engine, shutdown);
}

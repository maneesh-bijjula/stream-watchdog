# stream-watchdog

A **zero-dependency safe Rust** (`#![forbid(unsafe_code)]`, empty `[dependencies]`) streaming telemetry engine combining **marginal drop-one-label cardinality attribution** (HLL + Space-Saving), **graduated tenant-fair-share shedding**, **poison future-clock watermark quarantine**, a **Pareto completeness/latency regret curve**, **DDSketch (`α = 0.02`) quantiles** inside tumbling and sliding windows, **revisioned `retract_and_emit` late updates**, a **clean-room Gorilla-2015 DoD/XOR vs Chimp codec race** with **`0 ULP` bit-exact X-Ray**, a **raw TCP `:8126` backpressure listener**, **framed CRC32C WAL + immutable TSDB chunk segments**, a **deterministic Flight Recorder A/B policy replay lab**, and an embedded **React 19 / TypeScript / Tailwind** operator console.

**[Open Live Demo →](https://stream-watchdog.onrender.com)**

![stream-watchdog Overview showing live SSE telemetry, Conservation-of-Samples equation bar with DRIFT=0, Gorilla vs Chimp chunk race table, Poison-Clock count, and live incident injector](https://raw.githubusercontent.com/maneesh-bijjula/stream-watchdog/main/docs/screenshots/01-overview.png)

## Architecture

```mermaid
flowchart TD
    Clients["Producers (HTTP/1.1 JSON, Line Protocol, Raw TCP :8126)"]
    Replay["Flight Recorder & A/B Replay Engine (6 Deterministic Scenarios)"]
    Ingest["Zero-Dep HTTP/1.1, SSE & TCP Listeners (Deadlines, Backpressure)"]
    Dedup["Bounded Dedup Ring ((series_id, ts_ms) Retry Suppression)"]
    Guard["Cardinality Watchdog (HLL, Drop-One Attribution, Space-Saving, Memory Breaker)"]
    Policy["Graduated FSM (Normal -> Warn -> Rollup -> Shed -> Quarantine + Fair-Share)"]
    WM["Adaptive Watermarks (Poison Future-Clock Quarantine, Idle Eviction, Pareto Regret)"]
    Win["Tumbling/Sliding Windows (DDSketch p50/p95/p99 + Revisioned Ledger)"]
    SideOut["Bounded Late-Event Side-Output Ring"]
    OOO["Per-Series OOO Hot-Head Buffer (Monotonic Sort on Seal + Penalty Measure)"]
    Codec["Gorilla DoD/XOR vs Chimp Race (CRC32C, Zone Maps, 0-ULP X-Ray)"]
    WAL["Framed CRC32C WAL & Immutable TSDB Segments (Atomic Manifest + Isolation)"]
    Acct["Conservation Accounting (ingested == sum(outcomes), drift == 0)"]
    API["REST API, SSE /v1/events, Prometheus /metrics & Relabel YAML"]
    UI["Embedded React 19 / TypeScript / Tailwind 5-View Operator Console"]

    Clients --> Ingest
    Replay --> Ingest
    Ingest --> Dedup
    Dedup --> Guard
    Guard --> Policy
    Policy -->|Allowed / Rolled-Up| WM
    Policy -->|Shed / Quarantined| Acct
    WM --> Win
    WM -->|Late past grace| SideOut
    WM -->|On-time / within grace| OOO
    OOO --> Codec
    Codec --> WAL
    Dedup --> Acct
    WM --> Acct
    OOO --> Acct
    SideOut --> Acct
    Win --> API
    Codec --> API
    WAL --> API
    Guard --> API
    Acct --> API
    API --> UI
```

## Console Walkthrough

| Poison-Clock Radar, Pareto Regret Curve & Revisioned Windows | Marginal Drop-One-Label Cardinality Lab & Relabel YAML |
| :---: | :---: |
| ![Watermark radar flagging host-ntp-drift as POISON CLOCK at +35s, p-stalled as IDLE EVICTED, Pareto Regret curve with p95/p99 knee-points, DDSketch windows, and revision ledger](https://raw.githubusercontent.com/maneesh-bijjula/stream-watchdog/main/docs/screenshots/02-watermarks-radar.png) | ![Marginal drop-one-label cardinality lab attributing 63.8% reduction to user_id while exposing correlated container_id and pod_ip, tenant isolation lanes, and copyable Prometheus metric_relabel_configs YAML](https://raw.githubusercontent.com/maneesh-bijjula/stream-watchdog/main/docs/screenshots/03-cardinality-lab.png) |

| Gorilla vs Chimp Bit-Strip X-Ray & `0 ULP` Proof | Deterministic Flight Recorder — A/B Policy Replay |
| :---: | :---: |
| ![60-sample Wireshark-style bit-width heatmap comparing Chimp 424B win vs Gorilla 433B vs Delta-Only 606B vs Raw 960B with Sample 0 XOR hex diff and 0 ULP CRC32C verification](https://raw.githubusercontent.com/maneesh-bijjula/stream-watchdog/main/docs/screenshots/04-gorilla-chimp-xray.png) | ![Deterministic A/B policy replay on combinatorial-cardinality-bomb comparing blind_drop vs marginal_rollup preserving +49 rolled-up samples and cutting quarantined drops from 101 to 70 with drift=0](https://raw.githubusercontent.com/maneesh-bijjula/stream-watchdog/main/docs/screenshots/05-flight-recorder-ab.png) |

## Principal-Level Design Highlights

- **Marginal drop-one-label cardinality attribution:** Detects combinatorial cross-products and 1:1 correlated labels (`pod_ip` vs `container_id`) that single-key HLL misses. Rolls up toxic keys to `__other__`, isolates noisy tenants, supports shadow dry-run mode, and exports copy-pasteable Prometheus `metric_relabel_configs` YAML. ([ADR 0003](docs/adr/0003-marginal-cardinality-attribution-and-shedding.md))
- **Poison future-clock quarantine & Pareto Regret curve:** Separates NTP drift from network lag via cohort median signed offsets, evicts idle partitions, computes live `(allowed_lateness_ms, completeness_pct)` knee-points, maintains DDSketch (`α = 0.02`) quantiles across tumbling/sliding windows, and logs auditable `retract_and_emit` revisions. ([ADR 0004](docs/adr/0004-poison-clock-quarantine-and-watermark-regret.md))
- **Gorilla vs Chimp head-to-head codec race:** Clean-room Gorilla-2015 DoD/XOR races clean-room Chimp-style trailing-zero-aware XOR on every sealed chunk, measuring unsorted OOO penalties and proving `0 ULP` bit-exact round-trips via `/v1/chunks/{id}/xray`. ([ADR 0002](docs/adr/0002-gorilla-bit-format-and-ooo-staging.md), [ADR 0005](docs/adr/0005-chimp-vs-gorilla-codec-race.md))
- **Framed WAL + immutable TSDB segments (not an LSM tree):** CRC32C-checked WAL with torn-tail truncation and mid-file bit-flip quarantine, immutable chunk segments with zone maps and inverted label posting lists, atomic manifests with `.bak` fallback, and per-chunk fault isolation. ([ADR 0006](docs/adr/0006-sealed-chunk-wal-segments.md))
- **Zero-dependency safe Rust (`#![forbid(unsafe_code)]`):** Empty `[dependencies]` in `Cargo.toml`, deterministic tail latency, zero third-party CVE surface, embedded static asset serving for `web/dist`, and bounded SSE subscribers. ([ADR 0001](docs/adr/0001-rust-zero-dependency-data-plane.md))
- **Specs & Observability:** [api/openapi.yaml](api/openapi.yaml) (OpenAPI 3.1), [deploy/grafana/stream-watchdog-dashboard.json](deploy/grafana/stream-watchdog-dashboard.json), and [deploy/prometheus/alerts.yml](deploy/prometheus/alerts.yml).

## Verified Benchmarks (Apple Silicon release build)

### Gorilla vs Chimp Codec Race (`watchdog-cli bench-codec`, `n = 100,000` samples)

| Dataset | Raw (16 B/s) | Delta-Only | Gorilla (B/s) | Chimp (B/s) | Winner (Size) | Gorilla Enc / Dec* | Chimp Enc / Dec |
|---|---:|---:|---:|---:|---|---:|---:|
| `steady_gauge` | 1,600,000 B | 1,000,006 B | 31,275 B (0.313) | 71,898 B (0.719) | `gorilla` | 2.25 ms / 1.29 ms | 0.71 ms / 1.58 ms |
| `interleaved_ooo` | 1,600,000 B | 1,000,006 B | 481,266 B (4.813) | 521,890 B (5.219) | `gorilla` | 8.82 ms / 4.33 ms | 2.29 ms / 2.67 ms |
| `noisy_jitter` | 1,600,000 B | 1,000,006 B | 670,912 B (6.709) | 624,298 B (6.243) | `chimp` | 8.59 ms / 3.73 ms | 1.99 ms / 2.41 ms |

*\*Gorilla `encode_chunk` timing includes the embedded Chimp race size pass.*

`watchdog-cli verify-codec` (512 samples including `-0.0`, `+0.0`, subnormal, `f64::MIN/MAX`): `gorilla=1727B (3.373 B/s)`, `chimp=618B (1.207 B/s)`, `winner=chimp`, `crc32c=16521ce6`, `ulp_diff=0`.

### Concurrent Load Tests (`watchdog-loadtest`, loopback TCP)

| Workload | Points | Throughput | Errors | Batch p50 / p95 / p99 | Key Verified Outcome |
|---|---:|---:|---:|---|---|
| HTTP/1.1 steady (`4t × 100 × 200`, 5% OOO, 2% dup) | 80,000 | 426,414 pts/s | 0 | 1.71 / 2.30 / 2.80 ms | Gorilla `2.28 B/s` (`7.03x`) won 256/256 chunks vs Chimp `2.94 B/s`; `1,200` dupes suppressed; `drift=0` |
| Raw TCP `:8126` steady (`4t × 50 × 50`, per-line `ACK`) | 10,000 | 110,995 pts/s | 0 | 1.50 / 3.74 / 4.43 ms | `142` window revisions emitted; `drift=0` |
| HTTP/1.1 cardinality bomb (`2t × 50 × 100`, `tier=low`) | 10,000 | 119,229 pts/s | 0 | 1.75 / 2.26 / 3.83 ms | `250` shed, `2,000` quarantined, `0` blast radius to 64 healthy series; cumulative `100,000/100,000`, `drift=0` |

## Quick Start

```bash
# Build the React 19 console and run the single-binary server with live demo scenarios
cd web && npm ci && npm run build && cd ..
WATCHDOG_STATIC_DIR=./web/dist WATCHDOG_DEMO_MODE=true \
  WATCHDOG_LATE_POLICY=retract_and_emit WATCHDOG_METRIC_BUDGET=120 \
  WATCHDOG_TENANT_BUDGET=150 WATCHDOG_CHUNK_CAPACITY=64 \
  WATCHDOG_TCP_ADDR=0.0.0.0:8126 \
  cargo run --release --bin watchdog-server
```

Open `http://127.0.0.1:8080`. Container image: `docker build -t stream-watchdog .` or pull `ghcr.io/maneesh-bijjula/stream-watchdog:3.0.0`.

## Verification

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cd web && npm run typecheck && npm run build
```

Verified: **28 unit tests + 3 HTTP integration tests + 4 fault/crash/corruption/TCP/poison-clock tests passing**, zero clippy warnings, zero runtime Rust dependencies, and `0` vulnerabilities from `npm audit`.

## License

MIT

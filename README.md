# stream-watchdog

Zero-dependency safe Rust (`#![forbid(unsafe_code)]`) streaming telemetry engine with marginal drop-one-label cardinality attribution, graduated fair-share shedding, poison future-clock watermark quarantine, Pareto completeness/latency regret analysis, DDSketch quantiles, revisioned late windows, Gorilla vs Chimp time-series compression racing, raw TCP backpressure ingestion, and WAL + immutable chunk segments.

## Architecture

```mermaid
flowchart TD
    Clients["Producers (HTTP/1.1 JSON, Line Protocol, Raw TCP :8126)"]
    Ingest["Zero-Dep HTTP/1.1 & TCP Listeners (Deadlines, Backpressure Frames)"]
    Dedup["Bounded Dedup Ring ((series_id, ts_ms) Retry Suppression)"]
    Guard["Cardinality Watchdog (HLL, Drop-One Attribution, Space-Saving, Memory Breaker)"]
    Policy["Graduated FSM (Normal -> Warn -> Rollup -> Shed -> Quarantine + Tenant Fair-Share)"]
    WM["Adaptive Watermarks (Poison Future-Clock Quarantine, Idle Eviction, Pareto Regret)"]
    Win["Tumbling/Sliding Windows (DDSketch p50/p95/p99 + Revisioned Ledger)"]
    SideOut["Bounded Late-Event Side-Output Ring"]
    OOO["Per-Series OOO Hot-Head Buffer (Monotonic Sort on Seal + Penalty Measure)"]
    Codec["Gorilla DoD/XOR vs Chimp Race (CRC32C, Zone Maps, 0-ULP X-Ray)"]
    WAL["Framed CRC32C WAL & Immutable TSDB Segments (Atomic Manifest + Fault Isolation)"]
    Acct["Conservation Accounting (ingested == sum(outcomes), drift == 0)"]
    API["REST API, Prometheus /metrics, Relabel YAML, Grafana & Alerts"]

    Clients --> Ingest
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
```

## Principal-Level Design Highlights

- **Marginal drop-one-label cardinality attribution:** Goes beyond single-key HLL to detect combinatorial cross-products and 1:1 correlated labels (`pod_ip` vs `container_id`). Automatically rolls up offending keys to `__other__`, isolates noisy tenants, supports shadow dry-run mode, and exports copy-pasteable Prometheus `metric_relabel_configs` YAML (`/v1/watchdog/recommendations/prometheus`). ([ADR 0003](docs/adr/0003-marginal-cardinality-attribution-and-shedding.md))
- **Poison future-clock quarantine & Pareto Regret curve:** Separates NTP clock drift from network lag using each partition's signed offset relative to the healthy cohort median, evicts idle partitions, exposes `(allowed_lateness_ms, completeness_pct)` knee-points, computes DDSketch (`α = 0.02`) quantiles inside tumbling/sliding windows, and records auditable `retract_and_emit` revisions. ([ADR 0004](docs/adr/0004-poison-clock-quarantine-and-watermark-regret.md))
- **Gorilla vs Chimp head-to-head codec race:** Clean-room Gorilla-2015 DoD/XOR races clean-room Chimp-style trailing-zero-aware XOR on every sealed chunk, quantifying exact compression trade-offs and OOO penalty with `0 ULP` bit-exact verification via `/v1/chunks/{id}/xray`. ([ADR 0002](docs/adr/0002-gorilla-bit-format-and-ooo-staging.md), [ADR 0005](docs/adr/0005-chimp-vs-gorilla-codec-race.md))
- **Framed WAL + immutable TSDB segments (not an LSM tree):** CRC32C-checked WAL with torn-tail truncation and mid-file bit-flip quarantine, immutable chunk segments with zone maps and inverted label posting lists, atomic temp+sync+rename manifests with `.bak` fallback, and per-chunk corruption isolation. ([ADR 0006](docs/adr/0006-sealed-chunk-wal-segments.md))
- **Zero-dependency safe Rust (`#![forbid(unsafe_code)]`):** Empty `[dependencies]` in `Cargo.toml` for deterministic tail latency and zero third-party CVE surface. ([ADR 0001](docs/adr/0001-rust-zero-dependency-data-plane.md))
- **Operations & Specs:** OpenAPI 3.1 in [api/openapi.yaml](api/openapi.yaml), Grafana dashboard in [deploy/grafana/stream-watchdog-dashboard.json](deploy/grafana/stream-watchdog-dashboard.json), and Prometheus alerts in [deploy/prometheus/alerts.yml](deploy/prometheus/alerts.yml).

## Verified Benchmarks (`v2.0.0`, Apple Silicon release build)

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
WATCHDOG_TCP_ADDR=0.0.0.0:8126 WATCHDOG_DATA_DIR=./data \
  cargo run --release --bin watchdog-server
```

Key endpoints: `/v1/ingest/points`, `/v1/ingest/line`, `/v1/query/range`, `/v1/chunks/{id}/xray`, `/v1/watermarks`, `/v1/windows`, `/v1/revisions`, `/v1/late-events`, `/v1/watchdog/report`, `/v1/watchdog/rules`, `/v1/watchdog/shadow`, `/v1/watchdog/recommendations/prometheus`, `/v1/segments`, `/v1/segments/flush`, `/v1/accounting`, `/v1/stats`, `/metrics`, `/healthz`, `/readyz`.

## Verification

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Latest run: **28 unit tests + 3 HTTP integration tests + 4 fault/crash/corruption/TCP/poison-clock tests passing**, zero clippy warnings, zero runtime dependencies.

## Next (`v3.0.0`)

Deterministic Flight Recorder with A/B policy replay across 6 incident scenarios (`steady-prod`, `ntp-poison-clock`, `straggler-partition`, `combinatorial-cardinality-bomb`, `burst-backpressure`, `noisy-tenant-storm`), SSE live stream, React 19 / TypeScript / Tailwind 5-view operator console (Overview, Watermark & Poison-Clock Radar, Cardinality Attribution Lab, Gorilla vs Chimp Bit-X-Ray, Flight Recorder A/B Diff), 2x Retina screenshots, and live Render deployment.

## License

MIT

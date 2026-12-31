# stream-watchdog

Zero-dependency safe Rust (`#![forbid(unsafe_code)]`) streaming telemetry ingestion engine with Gorilla delta-of-delta + IEEE-754 XOR compression, out-of-order hot-head staging, per-partition event-time watermarks, duplicate/retry suppression, bit-level chunk X-Ray verification, and a conservation-of-samples accounting invariant.

## Architecture

```mermaid
flowchart TD
    Clients["Telemetry Producers (HTTP/1.1 JSON Batch & Text Line Protocol)"]
    HTTP["Zero-Dep HTTP/1.1 Server (Keep-Alive, Chunked, Slowloris Timeouts)"]
    Parse["Line & RFC 8259 JSON Parsers (Finite & Cardinality Validation)"]
    Dedup["Bounded Dedup Ring ((series_id, ts_ms) Retry Suppression)"]
    WM["Per-Partition Event-Time Watermarks (Global Min & Holdback Tracking)"]
    Win["Tumbling Window Engine (Open -> Fired -> Sealed)"]
    SideOut["Bounded Late-Event Side-Output Ring"]
    OOO["Per-Series OOO Hot-Head Buffer (Monotonic Sort on Seal + Penalty Measure)"]
    Gorilla["Gorilla Codec (DoD Timestamps + f64 XOR + CRC32C + Zone Maps)"]
    Query["Range Query Engine (Zone-Map Pruning & Step Downsampling)"]
    Xray["Chunk X-Ray Verifier (Per-Sample Bit Trace & 0-ULP Proof)"]
    Acct["Conservation Accounting (ingested == sum(outcomes), drift == 0)"]
    API["REST API, OpenAPI 3.1 & Prometheus /metrics"]

    Clients --> HTTP
    HTTP --> Parse
    Parse --> Dedup
    Dedup --> WM
    WM --> Win
    WM -->|Late past grace| SideOut
    WM -->|On-time / within grace| OOO
    OOO --> Gorilla
    Gorilla --> Query
    Gorilla --> Xray
    Parse --> Acct
    Dedup --> Acct
    WM --> Acct
    OOO --> Acct
    Query --> API
    Xray --> API
    SideOut --> API
    Acct --> API
```

## Key Design Decisions

- **Zero runtime dependencies & `#![forbid(unsafe_code)]`:** Empty `[dependencies]` in `Cargo.toml` for deterministic zero-GC tail latency and zero third-party CVE surface. See [ADR 0001](docs/adr/0001-rust-zero-dependency-data-plane.md).
- **Exact Gorilla invariants + OOO penalty quantification:** Clamps 5-bit leading zeros to `31`, stores 6-bit `(meaningful_len - 1)` to eliminate the classic 0-length bug, protects chunks with Castagnoli CRC32C, measures unsorted arrival encoding cost before sorting on seal, and exposes `/v1/chunks/{id}/xray` with live `0 ULP` round-trip verification. See [ADR 0002](docs/adr/0002-gorilla-bit-format-and-ooo-staging.md).
- **Zero-silent-drop accounting invariant:** Every sample entering the engine increments exactly one terminal outcome bucket (`accepted`, `rolled_up`, `side_output`, `late_dropped`, `shed`, `quarantined`, `deduped`, `invalid`), maintaining `drift == 0` at quiescence.
- **OpenAPI 3.1 contract:** Full specification in [api/openapi.yaml](api/openapi.yaml).

## Verified Benchmarks (`v1.0.0`, Apple Silicon release build)

### Gorilla Codec (`watchdog-cli bench-codec`, `n = 100,000` samples)

| Dataset | Raw (16 B/sample) | Delta-Only | Gorilla | Bytes/Sample | Ratio vs Raw | Encode | Decode |
|---|---:|---:|---:|---:|---:|---:|---:|
| `steady_gauge` | 1,600,000 B | 1,000,006 B | 31,275 B | 0.313 B | 51.16x | 0.93 ms (107.45M/s) | 0.72 ms (138.75M/s) |
| `interleaved_ooo` | 1,600,000 B | 1,000,006 B | 481,266 B | 4.813 B | 3.32x | 4.21 ms (23.78M/s) | 3.19 ms (31.37M/s) |
| `noisy_jitter` | 1,600,000 B | 1,000,006 B | 670,912 B | 6.709 B | 2.38x | 4.91 ms (20.36M/s) | 3.48 ms (28.70M/s) |

`watchdog-cli verify-codec`: `samples=512 compressed=1727B raw=8192B bytes/sample=3.373 ratio=4.74x crc32c=16521ce6 ulp_diff=0`.

### Concurrent HTTP/1.1 Load Test (`watchdog-loadtest`)

Run: `4 threads × 100 batches × 200 points = 80,000 points`, `64 series`, `5% OOO`, `2% duplicates`, keep-alive line protocol over loopback TCP:

- **Throughput:** `619,924 pts/s` (`0.129s` total, `0` errors)
- **Batch Latency (200 pts/batch):** `p50 = 1.07 ms`, `p95 = 1.87 ms`, `p99 = 2.17 ms`, `max = 7.33 ms`
- **Accounting:** `ingested=80000`, `accepted=73067`, `side_output=5733`, `deduped=1200`, `invalid=0`, **`drift=0`**
- **Compression (256 sealed chunks / 65,536 samples):** `148,905 B` vs `1,048,576 B` raw (`2.2721 B/sample`, `7.04x`), `624,817 B` delta-only, `164,423 B` unsorted Gorilla (`1.10x` OOO penalty avoided by hot-head sorting)

## Quick Start

```bash
cargo run --release --bin watchdog-server
```

Environment variables: `WATCHDOG_HTTP_ADDR` (`0.0.0.0:8080`), `WATCHDOG_ALLOWED_LATENESS_MS` (`2500`), `WATCHDOG_WINDOW_MS` (`10000`), `WATCHDOG_GRACE_MS` (`5000`), `WATCHDOG_FUTURE_SKEW_MS` (`60000`), `WATCHDOG_LATE_POLICY` (`side_output` | `drop_and_count`), `WATCHDOG_CHUNK_CAPACITY` (`256`), `WATCHDOG_MAX_SERIES` (`20000`), `WATCHDOG_DEMO_MODE` (`false`).

```bash
# Ingest line protocol
curl -X POST http://127.0.0.1:8080/v1/ingest/line \
  -H 'Content-Type: text/plain' \
  --data-binary $'http.latency,region=us-west,partition=p0 18.75 1767139200000\n'

# Inspect conservation accounting, watermarks, chunks, and Prometheus metrics
curl http://127.0.0.1:8080/v1/accounting
curl http://127.0.0.1:8080/v1/watermarks
curl http://127.0.0.1:8080/v1/chunks
curl http://127.0.0.1:8080/metrics

# Run codec verification and benchmarks
cargo run --release --bin watchdog-cli -- verify-codec
cargo run --release --bin watchdog-cli -- bench-codec
```

## Verification

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Latest run: 17 unit tests + 3 loopback HTTP integration tests passing, zero clippy warnings, zero runtime dependencies.

## Roadmap

- **`v2.0.0`:** Marginal drop-one-label cardinality attribution (HLL + Space-Saving), tenant fair-share shedding FSM, shadow dry-run + Prometheus `metric_relabel_configs` YAML exporter, poison future-clock watermark quarantine + Pareto Regret curve, sliding windows + DDSketch quantiles + revisioned `retract_and_emit` ledger, Chimp-style codec race vs Gorilla, raw TCP `:8126` listener with backpressure frames, WAL + sealed immutable TSDB segments, fault/crash/corruption test suite, Grafana dashboard + Prometheus alerts.
- **`v3.0.0`:** Deterministic Flight Recorder A/B policy replay, SSE live telemetry stream, React 19 / TypeScript / Tailwind 5-view operator console (Overview, Watermark & Poison-Clock Radar, Cardinality Attribution Lab, Gorilla vs Chimp Bit-X-Ray, Flight Recorder), 2x Retina screenshots, and live Render deployment.

## License

MIT

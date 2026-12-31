# ADR 0001: Zero-Dependency Safe Rust Data Plane

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

`stream-watchdog` ingests bursty, out-of-order telemetry streams, runs bit-level Gorilla delta-of-delta and IEEE-754 XOR compression on hot buffers, tracks multi-partition watermarks, and serves real-time query and inspection APIs.

We evaluated Go 1.27.5, Node 26.15.1, and Rust 1.101.0:
- Go excels at control planes and HTTP services, but maintaining large numbers of active time-series buffers and bit streams under bursty churn increases GC scan pressure unless off-heap byte arenas are manually managed.
- Node adds V8 GC pauses and larger runtime overhead for bit-level numeric encoding.
- Rust provides deterministic memory layout, zero garbage-collection pauses, explicit integer widths for bit-packed codecs, and compile-time safety without C++ undefined behavior.

## Decision

Implement the `stream-watchdog` engine, HTTP/1.1 server, CLI, and load generator in **Rust (edition 2021)** with:
1. **Zero external runtime dependencies** (`[dependencies]` empty in `Cargo.toml`).
2. **`#![forbid(unsafe_code)]`** at the crate and binary roots.
3. Clean-room implementations of Castagnoli CRC32C, RFC 8259 JSON parsing/escaping, text line protocol parsing, HTTP/1.1 framing (including keep-alive and chunked request bodies), and Prometheus exposition formatting.

## Consequences

- **Positive:** Zero third-party CVE surface in `Cargo.lock`, fast cold starts, predictable zero-GC tail latency, full control over backpressure/timeouts, and small static release artifacts.
- **Trade-off:** HTTP/2, TLS termination, and protobuf-based wire protocols are out of scope for the embedded server; deployments terminate TLS at the reverse proxy/ingress layer.

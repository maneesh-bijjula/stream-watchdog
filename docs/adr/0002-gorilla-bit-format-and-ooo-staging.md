# ADR 0002: Gorilla Bit Format Invariants and OOO Hot-Head Staging

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

Gorilla (Pelkonen et al., VLDB 2015) compresses timestamps with delta-of-delta (`D`) coding and IEEE-754 `f64` values with XOR window coding. Two classic implementation bugs and one streaming constraint frequently break production clones:
1. **5-bit leading-zero overflow:** Encoding `leading_zeros()` in 5 bits only represents `0..=31`, yet a non-zero 64-bit XOR can have up to `63` leading zeros.
2. **6-bit meaningful-length overflow:** Encoding `meaningful_len` directly in 6 bits wraps `64` to `0`.
3. **Out-of-order timestamps:** Direct streaming into Gorilla turns negative/alternating deltas into large delta-of-delta escapes, destroying compression ratios.

## Decision

1. **5-bit leading-zero clamp:** Store `stored_leading = xor.leading_zeros().min(31)`. Because `xor != 0`, `leading + trailing <= 63`, so `stored_leading + trailing <= 63` and any extra leading zeros remain safely inside the meaningful slice.
2. **6-bit `(meaningful_len - 1)` encoding:** Since `1 <= meaningful_len <= 64`, store `meaningful_len - 1` in 6 bits (`0..=63`) and decode as `read_bits(6) + 1`. Verify `leading + len <= 64` during decoding to reject corrupted bitstreams cleanly.
3. **Timestamp DoD escapes:** Use wrapping `i64` delta and delta-of-delta arithmetic with buckets `0` (1b), `[-63, 64]` (9b), `[-255, 256]` (12b), `[-2047, 2048]` (16b), `i32` (37b), and `i64` (69b) so all `i64` timestamps round-trip losslessly.
4. **OOO hot-head staging:** Buffer incoming samples per series up to `chunk_capacity`, measure the byte size had they been encoded in raw arrival order (`unsorted_gorilla_bytes`), then sort by `ts_ms` on seal so the committed Gorilla bitstream is strictly non-decreasing. Route post-seal late arrivals into a bounded overlay patch list merged lazily on range query.
5. **Per-chunk integrity and X-Ray:** Protect each sealed payload with CRC32C and expose `/v1/chunks/{id}/xray` with live bit-exact (`0 ULP`) round-trip verification.

## Consequences

- **Positive:** Bit-exact round-trip across `-0.0`, `+0.0`, subnormals, `f64::MIN/MAX`, and extreme `i64` timestamps; measurable OOO penalty quantification; zero silent corruption.
- **Trade-off:** Buffering hot-head samples adds a small bounded memory footprint per active series and requires merging hot/overlay buffers on range queries.

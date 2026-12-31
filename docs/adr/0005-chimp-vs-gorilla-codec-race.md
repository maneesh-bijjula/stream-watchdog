# ADR 0005: Head-to-Head Chimp vs Gorilla Codec Race

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

Gorilla-2015 excels on repeated/steady gauges and counters where `xor == 0` encodes in 1 bit. On noisy high-precision floating-point telemetry with few trailing zeros, Gorilla spends 11 control bits per window resize and wastes header overhead whenever the meaningful window shifts by a few bits.

## Decision

Implement a clean-room **Chimp-style trailing-zero-aware XOR float codec** (Liakos et al., VLDB 2022) sharing the exact same DoD timestamp coding as Gorilla:
- `00`: unchanged float (`xor == 0`, 2 bits)
- `01`: `trailing_zeros > 6` → 3-bit quantized leading bucket (`[0,8,12,16,18,20,22,24]`) + 6-bit `(center_len - 1)` + centered bits
- `10`: reuse previous leading-zero bucket (`64 - prev_lead` bits, zero header overhead)
- `11`: new 3-bit leading-zero bucket + `64 - lead` bits

Race Gorilla vs Chimp on every sealed chunk and expose `chimp_bytes`, `codec_winner`, and aggregate win/tie counts in `/v1/stats`, `/v1/chunks`, `/v1/chunks/{id}/xray`, and `watchdog-cli bench-codec`.

## Consequences

- **Positive:** Quantifies exactly when Gorilla's 1-bit `xor=0` wins (steady counters) versus when Chimp's quantized leading buckets win (noisy floating-point signals), both verified to `0 ULP` bit-exactness.
- **Trade-off:** Evaluating Chimp byte size during chunk sealing performs one extra lightweight encode pass per sealed chunk (amortized across `chunk_capacity` samples).

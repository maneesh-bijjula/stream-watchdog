# ADR 0006: Framed WAL and Sealed Immutable Chunk Segments (Not an LSM Tree)

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

Time-series workloads are predominantly append-only by time window and queried over `[series_id, start_ms, end_ms]` ranges. Building a generic LSM tree with multi-level SSTable compaction would duplicate scope already covered by `lsm-storage-engine` and add unnecessary write amplification for immutable compressed chunks.

## Decision

When `WATCHDOG_DATA_DIR` is configured, persist data using:
1. **Framed WAL (`wal/active.wal`):** `[magic "WDWL" | version u8 | flags u8 | len u32 | crc32c u32 | payload]` with configurable fsync (`always` / `interval` / `none`). On recovery, truncate torn tail bytes and quarantine mid-file CRC mismatches without discarding healthy surrounding frames.
2. **Immutable sealed segments (`segments/seg-XXXXXX/`):**
   - `chunks.bin`: self-framed Gorilla compressed blocks with per-block CRC32C.
   - `series.dict`: `series_id -> (series_key, metric)`.
   - `index.bin`: zone maps (`min_ts`, `max_ts`, `min_val`, `max_val`, `sum`, `offset`, `byte_len`, `crc32c`) plus inverted label posting lists.
   - `manifest.json` (+ `manifest.json.bak`): written via temp file + `sync_all` + atomic rename with automatic fallback to backup if primary manifest is torn.
3. **Fault isolation:** Corrupt chunk blocks increment `corrupt_chunks_isolated` and are skipped cleanly without crashing or impacting sibling series.

## Consequences

- **Positive:** Fast sequential writes, zero compaction stalls, deterministic crash/corruption recovery, and clear architectural separation from LSM engines.
- **Trade-off:** Out-of-order post-seal point updates remain in compact overlay chunks merged at query time rather than rewritten in place.

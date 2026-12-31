# ADR 0004: Poison Future-Clock Quarantine, Pareto Regret Curve, and Revisioned Windows

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

Naive `global_wm = min_p(max_event_ts_p - Δ)` fails in three real ways:
1. A single host whose NTP clock drifts minutes ahead jumps `max_event_ts` forward and classifies healthy hosts' samples as late.
2. A silent/dead partition pins `min_p` forever, freezing every downstream window.
3. Operators pick `Δ_allowed` by guesswork without quantifying completeness vs emission latency.

## Decision

1. **Poison future-clock quarantine:** Track each partition's signed offset `(event_ts - ingest_ts)` over a 32-sample sliding window. With at least 3 active partitions, compute the cohort median offset and quarantine any partition whose median offset exceeds the cohort median by `> poison_clock_threshold_ms` (default 20 s), excluding it from watermark advancement.
2. **Idle-source eviction:** Exclude any partition silent for `> idle_source_after_ms` (default 30 s) from global `min_p` holdback.
3. **Pareto Watermark Regret Curve:** Bin observed out-of-order arrival lags into fixed buckets (`0 ms .. 60,000 ms`) to expose live `(allowed_lateness_ms, completeness_pct)` trade-offs and recommend p95/p99 completeness knee-points.
4. **DDSketch quantiles + revisioned windows:** Maintain mergeable clean-room DDSketch (`α = 0.02`) inside tumbling and sliding windows. Under `retract_and_emit`, late updates to fired windows transition to `accumulating`, increment `revision`, and append an auditable delta record to `/v1/revisions`.

## Consequences

- **Positive:** Eliminates silent fleet-wide late drops from NTP drift and gives operators exact data-driven lateness tuning plus auditable late corrections.
- **Trade-off:** Poison detection requires at least 3 active partitions; 1- or 2-partition deployments rely on the hard `future_skew_ms` safety ceiling.

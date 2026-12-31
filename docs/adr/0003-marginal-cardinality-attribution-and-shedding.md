# ADR 0003: Marginal Drop-One-Label Cardinality Attribution and Graduated Shedding

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

Per-label HyperLogLog counts catch obvious unbounded labels (`user_id`, `trace_id`), but fail on two common production patterns:
1. **Combinatorial cross-products:** Four moderate labels (`pod × route × status × region`) can create hundreds of thousands of series while each key appears modest in isolation.
2. **1:1 correlated labels:** `pod_ip` and `container_id` both exhibit high cardinality, yet dropping only `pod_ip` eliminates almost zero series because `container_id` still partitions them identically.

In addition, binary "drop all traffic when over budget" black-holes golden-signal SLO metrics during noisy-neighbor incidents.

## Decision

1. **Drop-one-label marginal sketches:** For each tracked metric, maintain a `full_hll` over full series hashes plus one `drop_one_hll[k]` per non-protected label key `k` over `L \ {k}` (`p=10`, 1 KB per sketch). Rank labels by estimated marginal series reduction `((E(full) - E(drop_k)) / E(full)) * 100`.
2. **Space-Saving heavy hitters:** Track top `(metric, label_key)` offenders with bounded error guarantees (`count - max_error <= true_count <= count`).
3. **Graduated policy FSM with hysteresis:** Transition per metric through `Normal -> Warn (60%) -> Rollup (80%) -> Shed (95%) -> Quarantine (100%)` with a 15% hysteresis band and 4-sample cooldown to eliminate flapping.
4. **Preserve signal via rollup and tier priority:** Fold offending labels to `__other__` before dropping `tier=debug|low`; protect `tier=critical|slo` series.
5. **Tenant fair-share isolation & dry-run export:** Enforce per-tenant series caps so noisy tenants never evict healthy neighbors, support global/per-metric shadow dry-run mode, and emit copy-pasteable Prometheus `metric_relabel_configs` YAML.

## Consequences

- **Positive:** Pinpoints true multiplicative/uncorrelated cardinality drivers, avoids blind metric outages, and bridges directly into existing Prometheus pipelines.
- **Trade-off:** Adds `2 KB` per `(metric, label_key)` for value + drop-one HLL sketches (capped at 256 metrics × 16 labels).

//! Deterministic Flight Recorder scenarios and side-by-side A/B policy replay.

use crate::core::config::{Config, LatePolicy};
use crate::core::line::RawPoint;
use crate::engine::{now_ms, WatchdogEngine};
use std::collections::BTreeMap;
use std::time::Instant;

pub const SCENARIOS: &[(&str, &str)] = &[
    (
        "steady-prod",
        "Healthy multi-region checkout telemetry with mild jitter, retries, and occasional late arrivals.",
    ),
    (
        "ntp-poison-clock",
        "Three healthy hosts plus one host whose NTP clock drifts +35s into the future.",
    ),
    (
        "straggler-partition",
        "One silent partition stalls behind while active partitions continue advancing event time.",
    ),
    (
        "combinatorial-cardinality-bomb",
        "Cross-product explosion (route x status x user_id) plus 1:1 correlated pod_ip/container_id labels.",
    ),
    (
        "burst-backpressure",
        "Latency surge across critical SLO and debug/low-tier streams pushing memory & window budgets.",
    ),
    (
        "noisy-tenant-storm",
        "Tenant noisy-b floods unique series past fair-share cap while healthy-a SLOs stay protected.",
    ),
];

#[derive(Debug, Clone)]
pub struct ReplayOutcome {
    pub policy: String,
    pub duration_ms: f64,
    pub ingested: u64,
    pub accepted: u64,
    pub rolled_up: u64,
    pub side_output: u64,
    pub late_dropped: u64,
    pub shed: u64,
    pub quarantined: u64,
    pub deduped: u64,
    pub invalid: u64,
    pub drift: i64,
    pub active_series: usize,
    pub poison_quarantined: usize,
    pub idle_evicted: usize,
    pub revisions_emitted: usize,
    pub gorilla_bytes: u64,
    pub chimp_bytes: u64,
    pub codec_winner: &'static str,
    pub watermark_delta_from_now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct AbReplayResult {
    pub scenario: String,
    pub points_replayed: usize,
    pub a: ReplayOutcome,
    pub b: ReplayOutcome,
}

/// Builds a deterministic trace for `scenario` anchored around `anchor_ms`.
pub fn generate_scenario_trace(
    scenario: &str,
    anchor_ms: i64,
) -> Result<Vec<(RawPoint, i64)>, String> {
    let mut trace = Vec::new();
    match scenario {
        "steady-prod" => {
            for i in 0..160i64 {
                let ingest = anchor_ms - 18_000 + i * 100;
                for (pidx, part) in ["us-west-1a", "us-east-1b", "eu-central-1a"]
                    .iter()
                    .enumerate()
                {
                    let mut labels = base_labels("acme", "critical", part);
                    labels.insert("service".into(), "checkout-api".into());
                    let val = 18.0 + ((i as f64) * 0.19 + pidx as f64).sin() * 3.5;
                    let jitter = if i % 11 == 0 && pidx == 1 { -1_600 } else { 0 };
                    trace.push((
                        RawPoint {
                            metric: "http.server.latency_ms".into(),
                            labels: labels.clone(),
                            value: (val * 4.0).round() / 4.0,
                            ts_ms: Some(ingest + jitter),
                            partition: Some((*part).into()),
                        },
                        ingest,
                    ));
                    // Duplicate retry every 20 ticks.
                    if i % 20 == 0 && pidx == 0 {
                        trace.push((
                            RawPoint {
                                metric: "http.server.latency_ms".into(),
                                labels: labels.clone(),
                                value: (val * 4.0).round() / 4.0,
                                ts_ms: Some(ingest + jitter),
                                partition: Some((*part).into()),
                            },
                            ingest,
                        ));
                    }
                    // Steady counter-style gauge for Gorilla 1-bit XOR=0 illustration.
                    trace.push((
                        RawPoint {
                            metric: "k8s.pod.cpu_pct".into(),
                            labels,
                            value: if i % 8 == 0 { 42.5 } else { 42.0 },
                            ts_ms: Some(ingest),
                            partition: Some((*part).into()),
                        },
                        ingest,
                    ));
                }
                if i > 40 && i % 25 == 0 {
                    let mut labels = base_labels("acme", "standard", "eu-central-1a");
                    labels.insert("service".into(), "checkout-api".into());
                    trace.push((
                        RawPoint {
                            metric: "http.server.latency_ms".into(),
                            labels,
                            value: 64.5,
                            ts_ms: Some(ingest - 11_500),
                            partition: Some("eu-central-1a".into()),
                        },
                        ingest,
                    ));
                }
            }
        }
        "ntp-poison-clock" => {
            for i in 0..60i64 {
                let ingest = anchor_ms - 6_000 + i * 100;
                for part in ["host-a", "host-b", "host-c"] {
                    let mut labels = base_labels("acme", "critical", part);
                    labels.insert("service".into(), "payments-api".into());
                    trace.push((
                        RawPoint {
                            metric: "payments.latency_ms".into(),
                            labels,
                            value: 22.0 + ((i as f64) * 0.2).sin() * 2.5,
                            ts_ms: Some(ingest - 50),
                            partition: Some(part.into()),
                        },
                        ingest,
                    ));
                }
                // Poison host clock jumps +35s into the future (below 60s hard reject cap).
                let mut pl = base_labels("acme", "standard", "host-ntp-drift");
                pl.insert("service".into(), "payments-api".into());
                trace.push((
                    RawPoint {
                        metric: "payments.latency_ms".into(),
                        labels: pl,
                        value: 27.5,
                        ts_ms: Some(ingest + 35_000),
                        partition: Some("host-ntp-drift".into()),
                    },
                    ingest,
                ));
            }
        }
        "straggler-partition" => {
            for i in 0..80i64 {
                let ingest = anchor_ms - 35_000 + i * 400;
                // Partition p-stalled sends only first 5 ticks then goes silent (>10s idle).
                if i < 5 {
                    let mut ls = base_labels("acme", "standard", "p-stalled");
                    ls.insert("service".into(), "ingest-edge".into());
                    trace.push((
                        RawPoint {
                            metric: "edge.throughput_rps".into(),
                            labels: ls,
                            value: 140.0,
                            ts_ms: Some(ingest),
                            partition: Some("p-stalled".into()),
                        },
                        ingest,
                    ));
                }
                for part in ["p-fast-1", "p-fast-2"] {
                    let mut lf = base_labels("acme", "critical", part);
                    lf.insert("service".into(), "ingest-edge".into());
                    trace.push((
                        RawPoint {
                            metric: "edge.throughput_rps".into(),
                            labels: lf,
                            value: 220.0 + (i % 6) as f64 * 4.0,
                            ts_ms: Some(ingest),
                            partition: Some(part.into()),
                        },
                        ingest,
                    ));
                }
            }
        }
        "combinatorial-cardinality-bomb" => {
            let routes = ["/checkout", "/cart", "/search", "/profile"];
            let statuses = ["200", "201", "404", "500"];
            for i in 0..220i64 {
                let ingest = anchor_ms - 15_000 + i * 40;
                let mut labels = base_labels("growth", "standard", "us-west-1a");
                labels.insert("service".into(), "web-gateway".into());
                labels.insert("route".into(), routes[(i as usize) % routes.len()].into());
                labels.insert(
                    "status".into(),
                    statuses[((i / 4) as usize) % statuses.len()].into(),
                );
                // Correlated 1:1 pair (only 5 distinct pairs).
                let pod_idx = (i as usize) % 5;
                labels.insert("pod_ip".into(), format!("10.42.0.{pod_idx}"));
                labels.insert("container_id".into(), format!("ctr-{pod_idx}"));
                // Toxic unbounded label driving combinatorial explosion.
                labels.insert("user_id".into(), format!("u-{i:04}"));
                trace.push((
                    RawPoint {
                        metric: "gateway.request_ms".into(),
                        labels,
                        value: 14.25 + ((i % 13) as f64) * 0.5,
                        ts_ms: Some(ingest),
                        partition: Some("us-west-1a".into()),
                    },
                    ingest,
                ));
            }
        }
        "burst-backpressure" => {
            for i in 0..240i64 {
                let ingest = anchor_ms - 12_000 + i * 35;
                let tier = match i % 5 {
                    0 => "critical",
                    1 => "debug",
                    2 => "low",
                    _ => "standard",
                };
                let mut labels = base_labels("core", tier, "us-east-1b");
                labels.insert("service".into(), "search-ranker".into());
                labels.insert("trace_id".into(), format!("tr-{i:05}"));
                let val = if i % 7 == 0 {
                    95.0 + ((i as f64) * 0.7).sin() * 25.0
                } else {
                    16.0 + ((i as f64) * 0.3).cos() * 3.0
                };
                trace.push((
                    RawPoint {
                        metric: "search.query_ms".into(),
                        labels,
                        value: val,
                        ts_ms: Some(ingest),
                        partition: Some("us-east-1b".into()),
                    },
                    ingest,
                ));
            }
        }
        "noisy-tenant-storm" => {
            for i in 0..180i64 {
                let ingest = anchor_ms - 10_000 + i * 40;
                // Healthy tenant A golden signal.
                if i % 3 == 0 {
                    let mut la = base_labels("healthy-a", "critical", "us-west-1a");
                    la.insert("service".into(), "billing-slo".into());
                    trace.push((
                        RawPoint {
                            metric: "billing.checkout_ms".into(),
                            labels: la,
                            value: 19.5 + (i % 4) as f64 * 0.25,
                            ts_ms: Some(ingest),
                            partition: Some("us-west-1a".into()),
                        },
                        ingest,
                    ));
                }
                // Noisy tenant B explodes cardinality past fair-share cap.
                let mut lb = base_labels("noisy-b", "standard", "us-east-1b");
                lb.insert("service".into(), "ad-tracker".into());
                lb.insert("session_id".into(), format!("sess-{i:04}"));
                trace.push((
                    RawPoint {
                        metric: "ads.impression_ms".into(),
                        labels: lb,
                        value: 8.0 + (i % 9) as f64,
                        ts_ms: Some(ingest),
                        partition: Some("us-east-1b".into()),
                    },
                    ingest,
                ));
            }
        }
        other => return Err(format!("unknown replay scenario '{other}'")),
    }
    Ok(trace)
}

/// Runs a live scenario directly against the active server engine.
pub fn inject_scenario_live(engine: &WatchdogEngine, scenario: &str) -> Result<usize, String> {
    let trace = generate_scenario_trace(scenario, now_ms())?;
    let count = trace.len();
    for (pt, ingest_ts) in trace {
        engine.ingest_batch(vec![pt], ingest_ts);
    }
    engine.flush_all();
    Ok(count)
}

/// Replays the exact same deterministic trace through two isolated policy configs.
pub fn run_ab_replay(
    scenario: &str,
    policy_a: &str,
    policy_b: &str,
) -> Result<AbReplayResult, String> {
    let anchor = now_ms();
    let trace = generate_scenario_trace(scenario, anchor)?;
    let a = execute_isolated(policy_a, &trace, anchor)?;
    let b = execute_isolated(policy_b, &trace, anchor)?;
    Ok(AbReplayResult {
        scenario: scenario.to_string(),
        points_replayed: trace.len(),
        a,
        b,
    })
}

fn execute_isolated(
    policy: &str,
    trace: &[(RawPoint, i64)],
    anchor_ms: i64,
) -> Result<ReplayOutcome, String> {
    let cfg = config_for_policy(policy)?;
    let eng = WatchdogEngine::new(cfg);
    let t0 = Instant::now();
    for (pt, ingest_ts) in trace {
        eng.ingest_batch(vec![pt.clone()], *ingest_ts);
    }
    eng.flush_all();
    let duration_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    let s = eng.stats();
    let c = s.compression;
    let wm = s.watermarks;
    let a = s.accounting;
    let winner = if c.chimp_bytes > 0 && c.chimp_bytes < c.compressed_bytes {
        "chimp"
    } else if c.compressed_bytes < c.chimp_bytes {
        "gorilla"
    } else {
        "tie"
    };
    let wm_delta = wm
        .global_watermark_ms
        .map(|v| v.saturating_sub(anchor_ms))
        .unwrap_or(0);

    Ok(ReplayOutcome {
        policy: policy.to_string(),
        duration_ms,
        ingested: a.ingested,
        accepted: a.accepted,
        rolled_up: a.rolled_up,
        side_output: a.side_output,
        late_dropped: a.late_dropped,
        shed: a.shed,
        quarantined: a.quarantined,
        deduped: a.deduped,
        invalid: a.invalid,
        drift: a.drift,
        active_series: s.active_series,
        poison_quarantined: wm.poison_quarantined_count,
        idle_evicted: wm.idle_evicted_count,
        revisions_emitted: s.revisions_buffered,
        gorilla_bytes: c.compressed_bytes,
        chimp_bytes: c.chimp_bytes,
        codec_winner: winner,
        watermark_delta_from_now_ms: wm_delta,
    })
}

fn config_for_policy(policy: &str) -> Result<Config, String> {
    let base = Config {
        chunk_capacity: 64,
        allowed_lateness_ms: 2_000,
        window_ms: 5_000,
        slide_ms: 5_000,
        grace_ms: 5_000,
        ..Config::default()
    };
    match policy {
        "naive_watermark" => Ok(Config {
            poison_clock_threshold_ms: 600_000,
            idle_source_after_ms: 600_000,
            late_policy: LatePolicy::DropAndCount,
            metric_series_budget: 500,
            tenant_series_budget: 500,
            ..base
        }),
        "guarded_watermark" => Ok(Config {
            poison_clock_threshold_ms: 15_000,
            idle_source_after_ms: 10_000,
            late_policy: LatePolicy::RetractAndEmit,
            metric_series_budget: 500,
            tenant_series_budget: 500,
            ..base
        }),
        "blind_drop" => Ok(Config {
            metric_series_budget: 120,
            tenant_series_budget: 150,
            auto_enforce_rollup: false,
            late_policy: LatePolicy::DropAndCount,
            ..base
        }),
        "marginal_rollup" => Ok(Config {
            metric_series_budget: 120,
            tenant_series_budget: 150,
            auto_enforce_rollup: true,
            late_policy: LatePolicy::RetractAndEmit,
            ..base
        }),
        "strict_side_output" => Ok(Config {
            late_policy: LatePolicy::SideOutput,
            metric_series_budget: 50,
            tenant_series_budget: 60,
            auto_enforce_rollup: true,
            ..base
        }),
        other => Err(format!("unknown policy preset '{other}'")),
    }
}

fn base_labels(tenant: &str, tier: &str, partition: &str) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    labels.insert("tenant".into(), tenant.into());
    labels.insert("tier".into(), tier.into());
    labels.insert("region".into(), partition.into());
    labels.insert("partition".into(), partition.into());
    labels
}

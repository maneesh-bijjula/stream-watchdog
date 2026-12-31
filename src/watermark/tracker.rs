//! Adaptive per-partition event-time watermark tracker with:
//! - Poison future-clock quarantine (separates NTP drift from pipeline lag
//!   using cohort median offset across healthy partitions)
//! - Idle-source eviction so silent partitions never stall the global watermark
//! - Live Pareto Watermark Regret Curve (completeness % vs allowed lateness ms)

use std::collections::{BTreeMap, VecDeque};

const OFFSET_WINDOW: usize = 32;
/// Fixed latency buckets (ms) for computing the Pareto completeness/latency frontier.
const REGRET_BUCKETS_MS: &[i64] = &[
    0, 100, 250, 500, 1_000, 1_500, 2_000, 2_500, 3_500, 5_000, 7_500, 10_000, 15_000, 30_000,
    60_000,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionHealth {
    Active,
    IdleEvicted,
    PoisonClockQuarantined,
}

impl PartitionHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            PartitionHealth::Active => "active",
            PartitionHealth::IdleEvicted => "idle_evicted",
            PartitionHealth::PoisonClockQuarantined => "poison_clock_quarantined",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PartitionState {
    pub partition: String,
    pub max_event_ts_ms: i64,
    pub watermark_ms: i64,
    pub last_ingest_ts_ms: i64,
    pub median_offset_ms: i64,
    pub health: PartitionHealth,
    pub samples: u64,
    pub late_samples: u64,
    pub future_rejected: u64,
    offsets: VecDeque<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrivalClass {
    OnTime,
    LateWithinGrace { lateness_ms: i64, watermark_ms: i64 },
    LatePastGrace { lateness_ms: i64, watermark_ms: i64 },
    FutureSkewRejected { skew_ms: i64 },
}

#[derive(Debug, Clone)]
pub struct RegretPoint {
    pub allowed_lateness_ms: i64,
    pub completeness_pct: f64,
    pub late_drop_pct: f64,
}

#[derive(Debug, Clone)]
pub struct WatermarkSnapshot {
    pub global_watermark_ms: Option<i64>,
    pub holdback_partition: Option<String>,
    pub allowed_lateness_ms: i64,
    pub grace_ms: i64,
    pub future_skew_ms: i64,
    pub poison_clock_threshold_ms: i64,
    pub idle_source_after_ms: i64,
    pub cohort_median_offset_ms: i64,
    pub poison_quarantined_count: usize,
    pub idle_evicted_count: usize,
    pub recommended_lateness_p95_ms: i64,
    pub recommended_lateness_p99_ms: i64,
    pub regret_curve: Vec<RegretPoint>,
    pub partitions: Vec<PartitionState>,
}

#[derive(Debug)]
pub struct WatermarkTracker {
    allowed_lateness_ms: i64,
    grace_ms: i64,
    future_skew_ms: i64,
    poison_clock_threshold_ms: i64,
    idle_source_after_ms: i64,
    partitions: BTreeMap<String, PartitionState>,
    regret_counts: Vec<u64>,
    regret_overflow: u64,
    cohort_median_offset_ms: i64,
    last_eval_now_ms: i64,
}

impl WatermarkTracker {
    pub fn new(
        allowed_lateness_ms: i64,
        grace_ms: i64,
        future_skew_ms: i64,
        poison_clock_threshold_ms: i64,
        idle_source_after_ms: i64,
    ) -> Self {
        Self {
            allowed_lateness_ms,
            grace_ms,
            future_skew_ms,
            poison_clock_threshold_ms,
            idle_source_after_ms,
            partitions: BTreeMap::new(),
            regret_counts: vec![0u64; REGRET_BUCKETS_MS.len()],
            regret_overflow: 0,
            cohort_median_offset_ms: 0,
            last_eval_now_ms: 0,
        }
    }

    /// Evaluates `event_ts_ms` on `partition`, quarantining NTP poison clocks
    /// and evicting idle partitions before computing the global watermark.
    pub fn observe(
        &mut self,
        partition: &str,
        event_ts_ms: i64,
        ingest_ts_ms: i64,
    ) -> ArrivalClass {
        self.last_eval_now_ms = self.last_eval_now_ms.max(ingest_ts_ms);

        // Hard sanity ceiling rejects wildly malformed future timestamps immediately.
        if event_ts_ms.saturating_sub(ingest_ts_ms) > self.future_skew_ms {
            let skew_ms = event_ts_ms.saturating_sub(ingest_ts_ms);
            let entry = self
                .partitions
                .entry(partition.to_string())
                .or_insert_with(|| PartitionState {
                    partition: partition.to_string(),
                    max_event_ts_ms: ingest_ts_ms,
                    watermark_ms: ingest_ts_ms.saturating_sub(self.allowed_lateness_ms),
                    last_ingest_ts_ms: ingest_ts_ms,
                    median_offset_ms: 0,
                    health: PartitionHealth::Active,
                    samples: 0,
                    late_samples: 0,
                    future_rejected: 0,
                    offsets: VecDeque::with_capacity(OFFSET_WINDOW),
                });
            entry.future_rejected += 1;
            return ArrivalClass::FutureSkewRejected { skew_ms };
        }

        // Update partition offset ring & health before querying global watermark.
        let signed_offset = event_ts_ms.saturating_sub(ingest_ts_ms);
        let entry = self
            .partitions
            .entry(partition.to_string())
            .or_insert_with(|| PartitionState {
                partition: partition.to_string(),
                max_event_ts_ms: event_ts_ms,
                watermark_ms: event_ts_ms.saturating_sub(self.allowed_lateness_ms),
                last_ingest_ts_ms: ingest_ts_ms,
                median_offset_ms: signed_offset,
                health: PartitionHealth::Active,
                samples: 0,
                late_samples: 0,
                future_rejected: 0,
                offsets: VecDeque::with_capacity(OFFSET_WINDOW),
            });
        entry.samples += 1;
        entry.last_ingest_ts_ms = ingest_ts_ms;
        if entry.offsets.len() >= OFFSET_WINDOW {
            entry.offsets.pop_front();
        }
        entry.offsets.push_back(signed_offset);
        entry.median_offset_ms = median_of(&entry.offsets);

        self.refresh_partition_health(ingest_ts_ms);

        // Compute current healthy watermark BEFORE advancing this sample's partition max.
        let prev_global = self.global_watermark();

        let (part_health, part_wm) = {
            let p = self.partitions.get_mut(partition).unwrap();
            if p.health != PartitionHealth::PoisonClockQuarantined
                && event_ts_ms > p.max_event_ts_ms
            {
                p.max_event_ts_ms = event_ts_ms;
                let candidate = event_ts_ms.saturating_sub(self.allowed_lateness_ms);
                if candidate > p.watermark_ms {
                    p.watermark_ms = candidate;
                }
            }
            (p.health, p.watermark_ms)
        };

        // Record observed lateness lag relative to watermark baseline for Pareto regret curve.
        let observed_lag_ms = if let Some(wm) = prev_global {
            (wm.saturating_add(self.allowed_lateness_ms))
                .saturating_sub(event_ts_ms)
                .max(0)
        } else {
            0
        };
        self.record_regret_lag(observed_lag_ms);

        // Poison-clock sources never get to define lateness for themselves or healthy peers.
        if part_health == PartitionHealth::PoisonClockQuarantined {
            return ArrivalClass::OnTime;
        }

        let wm = prev_global.unwrap_or(part_wm);
        if event_ts_ms < wm {
            let lateness_ms = wm.saturating_sub(event_ts_ms);
            if let Some(p) = self.partitions.get_mut(partition) {
                p.late_samples += 1;
            }
            if lateness_ms <= self.grace_ms {
                ArrivalClass::LateWithinGrace {
                    lateness_ms,
                    watermark_ms: wm,
                }
            } else {
                ArrivalClass::LatePastGrace {
                    lateness_ms,
                    watermark_ms: wm,
                }
            }
        } else {
            ArrivalClass::OnTime
        }
    }

    pub fn refresh_partition_health(&mut self, now_ms: i64) {
        self.last_eval_now_ms = self.last_eval_now_ms.max(now_ms);
        let mut active_offsets: Vec<i64> = self
            .partitions
            .values()
            .filter(|p| now_ms.saturating_sub(p.last_ingest_ts_ms) <= self.idle_source_after_ms)
            .map(|p| p.median_offset_ms)
            .collect();

        if !active_offsets.is_empty() {
            active_offsets.sort_unstable();
            self.cohort_median_offset_ms = active_offsets[active_offsets.len() / 2];
        }

        let can_detect_poison = active_offsets.len() >= 3;
        for p in self.partitions.values_mut() {
            if now_ms.saturating_sub(p.last_ingest_ts_ms) > self.idle_source_after_ms {
                p.health = PartitionHealth::IdleEvicted;
            } else if can_detect_poison
                && p.median_offset_ms
                    .saturating_sub(self.cohort_median_offset_ms)
                    > self.poison_clock_threshold_ms
            {
                p.health = PartitionHealth::PoisonClockQuarantined;
            } else {
                p.health = PartitionHealth::Active;
            }
        }
    }

    fn record_regret_lag(&mut self, lag_ms: i64) {
        for (idx, &edge) in REGRET_BUCKETS_MS.iter().enumerate() {
            if lag_ms <= edge {
                self.regret_counts[idx] += 1;
                return;
            }
        }
        self.regret_overflow += 1;
    }

    pub fn global_watermark(&self) -> Option<i64> {
        let mut min_wm: Option<i64> = None;
        for p in self.partitions.values() {
            if p.health == PartitionHealth::Active
                && min_wm.map_or(true, |cur| p.watermark_ms < cur)
            {
                min_wm = Some(p.watermark_ms);
            }
        }
        min_wm.or_else(|| self.partitions.values().map(|p| p.watermark_ms).min())
    }

    pub fn snapshot(&self) -> WatermarkSnapshot {
        let mut min_wm: Option<i64> = None;
        let mut holdback = None;
        let mut poison_cnt = 0usize;
        let mut idle_cnt = 0usize;

        for p in self.partitions.values() {
            match p.health {
                PartitionHealth::PoisonClockQuarantined => poison_cnt += 1,
                PartitionHealth::IdleEvicted => idle_cnt += 1,
                PartitionHealth::Active => {
                    if min_wm.map_or(true, |cur| p.watermark_ms < cur) {
                        min_wm = Some(p.watermark_ms);
                        holdback = Some(p.partition.clone());
                    }
                }
            }
        }

        let total: u64 = self.regret_counts.iter().sum::<u64>() + self.regret_overflow;
        let mut cumulative = 0u64;
        let mut curve = Vec::with_capacity(REGRET_BUCKETS_MS.len());
        let mut rec_p95 = self.allowed_lateness_ms;
        let mut rec_p99 = self.allowed_lateness_ms;
        let mut found_95 = false;
        let mut found_99 = false;

        for (&edge, &cnt) in REGRET_BUCKETS_MS.iter().zip(self.regret_counts.iter()) {
            cumulative += cnt;
            let comp = if total == 0 {
                100.0
            } else {
                (cumulative as f64 / total as f64) * 100.0
            };
            if !found_95 && comp >= 95.0 {
                rec_p95 = edge;
                found_95 = true;
            }
            if !found_99 && comp >= 99.0 {
                rec_p99 = edge;
                found_99 = true;
            }
            curve.push(RegretPoint {
                allowed_lateness_ms: edge,
                completeness_pct: comp,
                late_drop_pct: (100.0 - comp).max(0.0),
            });
        }

        WatermarkSnapshot {
            global_watermark_ms: min_wm,
            holdback_partition: holdback,
            allowed_lateness_ms: self.allowed_lateness_ms,
            grace_ms: self.grace_ms,
            future_skew_ms: self.future_skew_ms,
            poison_clock_threshold_ms: self.poison_clock_threshold_ms,
            idle_source_after_ms: self.idle_source_after_ms,
            cohort_median_offset_ms: self.cohort_median_offset_ms,
            poison_quarantined_count: poison_cnt,
            idle_evicted_count: idle_cnt,
            recommended_lateness_p95_ms: rec_p95,
            recommended_lateness_p99_ms: rec_p99,
            regret_curve: curve,
            partitions: self.partitions.values().cloned().collect(),
        }
    }
}

fn median_of(values: &VecDeque<i64>) -> i64 {
    if values.is_empty() {
        return 0;
    }
    let mut tmp: Vec<i64> = values.iter().copied().collect();
    tmp.sort_unstable();
    tmp[tmp.len() / 2]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quarantines_ntp_poison_clock_without_dropping_healthy_hosts() {
        let mut t = WatermarkTracker::new(2_000, 3_000, 60_000, 15_000, 30_000);
        let now = 1_000_000i64;
        // Three healthy hosts near `now`.
        for i in 0..5 {
            assert_eq!(
                t.observe("h1", now + i * 100, now + i * 100),
                ArrivalClass::OnTime
            );
            assert_eq!(
                t.observe("h2", now + i * 100 - 50, now + i * 100),
                ArrivalClass::OnTime
            );
            assert_eq!(
                t.observe("h3", now + i * 100 - 100, now + i * 100),
                ArrivalClass::OnTime
            );
        }
        // One host with NTP drifted +35 seconds ahead (below hard 60s reject cap).
        for i in 0..5 {
            let _ = t.observe("poison", now + 35_000 + i * 100, now + i * 100);
        }
        let snap = t.snapshot();
        assert_eq!(snap.poison_quarantined_count, 1);
        let global_wm = snap.global_watermark_ms.unwrap();
        assert!(
            global_wm < now + 1_000,
            "poison host jumped global watermark to {global_wm} (now={now})"
        );
        // Healthy host continues to arrive strictly on time.
        assert_eq!(t.observe("h1", now + 500, now + 600), ArrivalClass::OnTime);
    }

    #[test]
    fn evicts_idle_partition_so_global_watermark_advances() {
        let mut t = WatermarkTracker::new(1_000, 2_000, 60_000, 15_000, 10_000);
        assert_eq!(t.observe("slow", 1_000, 1_000), ArrivalClass::OnTime);
        assert_eq!(t.observe("fast", 2_000, 2_000), ArrivalClass::OnTime);
        assert_eq!(t.global_watermark(), Some(0));

        // 15 seconds later only "fast" reports; "slow" is idle-evicted.
        assert_eq!(t.observe("fast", 17_000, 17_000), ArrivalClass::OnTime);
        let snap = t.snapshot();
        assert_eq!(snap.idle_evicted_count, 1);
        assert_eq!(snap.global_watermark_ms, Some(16_000));
    }
}

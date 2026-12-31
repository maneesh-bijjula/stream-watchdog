//! Per-partition bounded out-of-orderness event-time watermark tracker.

use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct PartitionState {
    pub partition: String,
    pub max_event_ts_ms: i64,
    pub watermark_ms: i64,
    pub last_ingest_ts_ms: i64,
    pub samples: u64,
    pub late_samples: u64,
    pub future_rejected: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrivalClass {
    OnTime,
    LateWithinGrace { lateness_ms: i64, watermark_ms: i64 },
    LatePastGrace { lateness_ms: i64, watermark_ms: i64 },
    FutureSkewRejected { skew_ms: i64 },
}

#[derive(Debug, Clone)]
pub struct WatermarkSnapshot {
    pub global_watermark_ms: Option<i64>,
    pub holdback_partition: Option<String>,
    pub allowed_lateness_ms: i64,
    pub grace_ms: i64,
    pub future_skew_ms: i64,
    pub partitions: Vec<PartitionState>,
}

#[derive(Debug)]
pub struct WatermarkTracker {
    allowed_lateness_ms: i64,
    grace_ms: i64,
    future_skew_ms: i64,
    partitions: BTreeMap<String, PartitionState>,
}

impl WatermarkTracker {
    pub fn new(allowed_lateness_ms: i64, grace_ms: i64, future_skew_ms: i64) -> Self {
        Self {
            allowed_lateness_ms,
            grace_ms,
            future_skew_ms,
            partitions: BTreeMap::new(),
        }
    }

    /// Evaluates `event_ts_ms` on `partition` against current watermark and updates state.
    pub fn observe(
        &mut self,
        partition: &str,
        event_ts_ms: i64,
        ingest_ts_ms: i64,
    ) -> ArrivalClass {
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
                    samples: 0,
                    late_samples: 0,
                    future_rejected: 0,
                });
            entry.future_rejected += 1;
            return ArrivalClass::FutureSkewRejected { skew_ms };
        }

        let current_global = self.global_watermark();
        let entry = self
            .partitions
            .entry(partition.to_string())
            .or_insert_with(|| PartitionState {
                partition: partition.to_string(),
                max_event_ts_ms: event_ts_ms,
                watermark_ms: event_ts_ms.saturating_sub(self.allowed_lateness_ms),
                last_ingest_ts_ms: ingest_ts_ms,
                samples: 0,
                late_samples: 0,
                future_rejected: 0,
            });
        entry.samples += 1;
        entry.last_ingest_ts_ms = ingest_ts_ms;
        if event_ts_ms > entry.max_event_ts_ms {
            entry.max_event_ts_ms = event_ts_ms;
            let candidate = event_ts_ms.saturating_sub(self.allowed_lateness_ms);
            if candidate > entry.watermark_ms {
                entry.watermark_ms = candidate;
            }
        }

        let wm = current_global.unwrap_or(entry.watermark_ms);
        if event_ts_ms < wm {
            let lateness_ms = wm.saturating_sub(event_ts_ms);
            entry.late_samples += 1;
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

    pub fn global_watermark(&self) -> Option<i64> {
        self.partitions.values().map(|p| p.watermark_ms).min()
    }

    pub fn snapshot(&self) -> WatermarkSnapshot {
        let mut min_wm: Option<i64> = None;
        let mut holdback = None;
        for p in self.partitions.values() {
            if min_wm.map_or(true, |cur| p.watermark_ms < cur) {
                min_wm = Some(p.watermark_ms);
                holdback = Some(p.partition.clone());
            }
        }
        WatermarkSnapshot {
            global_watermark_ms: min_wm,
            holdback_partition: holdback,
            allowed_lateness_ms: self.allowed_lateness_ms,
            grace_ms: self.grace_ms,
            future_skew_ms: self.future_skew_ms,
            partitions: self.partitions.values().cloned().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_global_min_and_classifies_late_vs_future_skew() {
        let mut t = WatermarkTracker::new(2_000, 3_000, 10_000);
        assert_eq!(t.observe("p0", 10_000, 10_000), ArrivalClass::OnTime);
        assert_eq!(t.observe("p1", 12_000, 12_000), ArrivalClass::OnTime);
        // p0 holds back global watermark at 8_000.
        assert_eq!(t.global_watermark(), Some(8_000));
        assert_eq!(t.snapshot().holdback_partition.as_deref(), Some("p0"));

        assert_eq!(
            t.observe("p1", 6_500, 12_000),
            ArrivalClass::LateWithinGrace {
                lateness_ms: 1_500,
                watermark_ms: 8_000,
            }
        );
        assert_eq!(
            t.observe("p1", 4_000, 12_000),
            ArrivalClass::LatePastGrace {
                lateness_ms: 4_000,
                watermark_ms: 8_000,
            }
        );
        assert!(matches!(
            t.observe("p1", 50_000, 12_000),
            ArrivalClass::FutureSkewRejected { .. }
        ));
    }
}

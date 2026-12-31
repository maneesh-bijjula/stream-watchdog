//! Tumbling & sliding event-time window engine with DDSketch quantiles,
//! bounded late-event side output, and revisioned `retract_and_emit` ledger.

use crate::watermark::ddsketch::DdSketch;
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowState {
    Open,
    Fired,
    Accumulating,
    Sealed,
}

impl WindowState {
    pub fn as_str(self) -> &'static str {
        match self {
            WindowState::Open => "open",
            WindowState::Fired => "fired",
            WindowState::Accumulating => "accumulating",
            WindowState::Sealed => "sealed",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WindowBucket {
    pub series_id: u64,
    pub series_key: String,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub late_count: u64,
    pub revision: u32,
    pub state: WindowState,
}

impl WindowBucket {
    pub fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum / (self.count as f64)
        }
    }
}

#[derive(Debug, Clone)]
struct InternalWindow {
    bucket: WindowBucket,
    sketch: DdSketch,
}

#[derive(Debug, Clone)]
pub struct LateEventRecord {
    pub seq: u64,
    pub series_key: String,
    pub partition: String,
    pub event_ts_ms: i64,
    pub ingest_ts_ms: i64,
    pub watermark_at_arrival_ms: i64,
    pub lateness_ms: i64,
    pub window_start_ms: i64,
    pub value: f64,
    pub reason: &'static str,
}

#[derive(Debug, Clone)]
pub struct RevisionRecord {
    pub seq: u64,
    pub series_key: String,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub revision: u32,
    pub prev_count: u64,
    pub new_count: u64,
    pub prev_sum: f64,
    pub new_sum: f64,
    pub delta_value: f64,
    pub cause_partition: String,
    pub lateness_ms: i64,
    pub watermark_at_arrival_ms: i64,
}

#[derive(Debug, Clone)]
pub struct LateEventInput {
    pub series_key: String,
    pub partition: String,
    pub event_ts_ms: i64,
    pub ingest_ts_ms: i64,
    pub watermark_at_arrival_ms: i64,
    pub lateness_ms: i64,
    pub value: f64,
    pub reason: &'static str,
}

#[derive(Debug, Clone)]
pub struct SampleWindowInput<'a> {
    pub series_id: u64,
    pub series_key: &'a str,
    pub ts_ms: i64,
    pub value: f64,
    pub is_late: bool,
    pub partition: &'a str,
    pub lateness_ms: i64,
    pub watermark_at_arrival_ms: i64,
}

#[derive(Debug)]
pub struct WindowEngine {
    window_ms: i64,
    slide_ms: i64,
    grace_ms: i64,
    max_windows: usize,
    windows: BTreeMap<(i64, u64), InternalWindow>,
    side_output: VecDeque<LateEventRecord>,
    side_output_cap: usize,
    revisions: VecDeque<RevisionRecord>,
    revisions_cap: usize,
    late_seq: u64,
    rev_seq: u64,
}

impl WindowEngine {
    pub fn new(
        window_ms: i64,
        slide_ms: i64,
        grace_ms: i64,
        max_windows: usize,
        side_output_cap: usize,
    ) -> Self {
        Self {
            window_ms: window_ms.max(1),
            slide_ms: slide_ms.clamp(1, window_ms.max(1)),
            grace_ms,
            max_windows,
            windows: BTreeMap::new(),
            side_output: VecDeque::with_capacity(side_output_cap.min(512)),
            side_output_cap,
            revisions: VecDeque::with_capacity(256),
            revisions_cap: side_output_cap.max(128),
            late_seq: 0,
            rev_seq: 0,
        }
    }

    #[inline]
    pub fn window_start(&self, ts_ms: i64) -> i64 {
        ts_ms.div_euclid(self.slide_ms) * self.slide_ms
    }

    /// Returns all overlapping `[start, start + window_ms)` starts covering `ts_ms`.
    fn covering_windows(&self, ts_ms: i64) -> Vec<i64> {
        let mut starts = Vec::new();
        let last_start = ts_ms.div_euclid(self.slide_ms) * self.slide_ms;
        let mut s = last_start;
        let min_start = ts_ms - self.window_ms;
        while s > min_start && starts.len() < 16 {
            if ts_ms >= s && ts_ms < s.saturating_add(self.window_ms) {
                starts.push(s);
            }
            s = s.saturating_sub(self.slide_ms);
        }
        starts
    }

    pub fn add_sample(&mut self, input: SampleWindowInput<'_>) {
        let starts = self.covering_windows(input.ts_ms);
        for start in starts {
            let end = start.saturating_add(self.window_ms);
            let entry = self
                .windows
                .entry((start, input.series_id))
                .or_insert_with(|| InternalWindow {
                    bucket: WindowBucket {
                        series_id: input.series_id,
                        series_key: input.series_key.to_string(),
                        window_start_ms: start,
                        window_end_ms: end,
                        count: 0,
                        sum: 0.0,
                        min: input.value,
                        max: input.value,
                        p50: input.value,
                        p95: input.value,
                        p99: input.value,
                        late_count: 0,
                        revision: 1,
                        state: WindowState::Open,
                    },
                    sketch: DdSketch::new(0.02, 128),
                });

            let was_fired = matches!(
                entry.bucket.state,
                WindowState::Fired | WindowState::Accumulating | WindowState::Sealed
            );
            let prev_count = entry.bucket.count;
            let prev_sum = entry.bucket.sum;

            entry.bucket.count += 1;
            entry.bucket.sum += input.value;
            if input.value < entry.bucket.min {
                entry.bucket.min = input.value;
            }
            if input.value > entry.bucket.max {
                entry.bucket.max = input.value;
            }
            entry.sketch.add(input.value);
            entry.bucket.p50 = entry.sketch.quantile(0.50).unwrap_or(input.value);
            entry.bucket.p95 = entry.sketch.quantile(0.95).unwrap_or(input.value);
            entry.bucket.p99 = entry.sketch.quantile(0.99).unwrap_or(input.value);

            if input.is_late {
                entry.bucket.late_count += 1;
                if was_fired {
                    entry.bucket.revision += 1;
                    entry.bucket.state = WindowState::Accumulating;
                    self.rev_seq += 1;
                    if self.revisions.len() >= self.revisions_cap {
                        self.revisions.pop_front();
                    }
                    self.revisions.push_back(RevisionRecord {
                        seq: self.rev_seq,
                        series_key: input.series_key.to_string(),
                        window_start_ms: start,
                        window_end_ms: end,
                        revision: entry.bucket.revision,
                        prev_count,
                        new_count: entry.bucket.count,
                        prev_sum,
                        new_sum: entry.bucket.sum,
                        delta_value: input.value,
                        cause_partition: input.partition.to_string(),
                        lateness_ms: input.lateness_ms,
                        watermark_at_arrival_ms: input.watermark_at_arrival_ms,
                    });
                }
            }
        }

        while self.windows.len() > self.max_windows {
            if let Some(first_key) = self.windows.keys().next().copied() {
                self.windows.remove(&first_key);
            } else {
                break;
            }
        }
    }

    pub fn advance_watermark(&mut self, global_wm_ms: i64) {
        for win in self.windows.values_mut() {
            if global_wm_ms >= win.bucket.window_end_ms.saturating_add(self.grace_ms) {
                win.bucket.state = WindowState::Sealed;
            } else if global_wm_ms >= win.bucket.window_end_ms
                && win.bucket.state == WindowState::Open
            {
                win.bucket.state = WindowState::Fired;
            }
        }
    }

    pub fn record_side_output(&mut self, input: LateEventInput) {
        if self.side_output_cap == 0 {
            return;
        }
        self.late_seq += 1;
        if self.side_output.len() >= self.side_output_cap {
            self.side_output.pop_front();
        }
        let window_start_ms = self.window_start(input.event_ts_ms);
        self.side_output.push_back(LateEventRecord {
            seq: self.late_seq,
            series_key: input.series_key,
            partition: input.partition,
            event_ts_ms: input.event_ts_ms,
            ingest_ts_ms: input.ingest_ts_ms,
            watermark_at_arrival_ms: input.watermark_at_arrival_ms,
            lateness_ms: input.lateness_ms,
            window_start_ms,
            value: input.value,
            reason: input.reason,
        });
    }

    pub fn recent_windows(&self, limit: usize) -> Vec<WindowBucket> {
        self.windows
            .values()
            .rev()
            .take(limit)
            .map(|w| w.bucket.clone())
            .collect()
    }

    pub fn recent_late_events(&self, limit: usize) -> Vec<LateEventRecord> {
        self.side_output.iter().rev().take(limit).cloned().collect()
    }

    pub fn recent_revisions(&self, limit: usize) -> Vec<RevisionRecord> {
        self.revisions.iter().rev().take(limit).cloned().collect()
    }

    pub fn active_window_count(&self) -> usize {
        self.windows.len()
    }

    pub fn side_output_len(&self) -> usize {
        self.side_output.len()
    }

    pub fn revision_count(&self) -> usize {
        self.revisions.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emits_revision_when_late_sample_updates_fired_window() {
        let mut eng = WindowEngine::new(10_000, 10_000, 5_000, 64, 16);
        eng.add_sample(SampleWindowInput {
            series_id: 1,
            series_key: "cpu",
            ts_ms: 12_000,
            value: 10.0,
            is_late: false,
            partition: "p0",
            lateness_ms: 0,
            watermark_at_arrival_ms: 10_000,
        });
        eng.advance_watermark(21_000);
        assert_eq!(eng.recent_windows(1)[0].state, WindowState::Fired);

        eng.add_sample(SampleWindowInput {
            series_id: 1,
            series_key: "cpu",
            ts_ms: 14_000,
            value: 20.0,
            is_late: true,
            partition: "p1",
            lateness_ms: 7_000,
            watermark_at_arrival_ms: 21_000,
        });
        let w = &eng.recent_windows(1)[0];
        assert_eq!(w.state, WindowState::Accumulating);
        assert_eq!(w.revision, 2);
        assert_eq!(w.sum, 30.0);
        let revs = eng.recent_revisions(10);
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].revision, 2);
        assert_eq!(revs[0].delta_value, 20.0);
        assert_eq!(revs[0].cause_partition, "p1");
    }

    #[test]
    fn sliding_windows_cover_overlapping_buckets() {
        let mut eng = WindowEngine::new(10_000, 5_000, 2_000, 64, 16);
        eng.add_sample(SampleWindowInput {
            series_id: 7,
            series_key: "lat",
            ts_ms: 12_000,
            value: 50.0,
            is_late: false,
            partition: "p0",
            lateness_ms: 0,
            watermark_at_arrival_ms: 10_000,
        });
        // 12_000 falls into [5_000, 15_000) and [10_000, 20_000).
        assert_eq!(eng.active_window_count(), 2);
    }
}

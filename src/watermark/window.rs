//! Tumbling event-time window engine and bounded late-event side output ring.

use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowState {
    Open,
    Fired,
    Sealed,
}

impl WindowState {
    pub fn as_str(self) -> &'static str {
        match self {
            WindowState::Open => "open",
            WindowState::Fired => "fired",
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
    pub late_count: u64,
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

#[derive(Debug)]
pub struct WindowEngine {
    window_ms: i64,
    grace_ms: i64,
    max_windows: usize,
    windows: BTreeMap<(i64, u64), WindowBucket>,
    side_output: VecDeque<LateEventRecord>,
    side_output_cap: usize,
    late_seq: u64,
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

impl WindowEngine {
    pub fn new(window_ms: i64, grace_ms: i64, max_windows: usize, side_output_cap: usize) -> Self {
        Self {
            window_ms,
            grace_ms,
            max_windows,
            windows: BTreeMap::new(),
            side_output: VecDeque::with_capacity(side_output_cap.min(512)),
            side_output_cap,
            late_seq: 0,
        }
    }

    #[inline]
    pub fn window_start(&self, ts_ms: i64) -> i64 {
        ts_ms.div_euclid(self.window_ms) * self.window_ms
    }

    pub fn add_sample(
        &mut self,
        series_id: u64,
        series_key: &str,
        ts_ms: i64,
        value: f64,
        is_late: bool,
    ) {
        let start = self.window_start(ts_ms);
        let end = start.saturating_add(self.window_ms);
        let entry = self
            .windows
            .entry((start, series_id))
            .or_insert_with(|| WindowBucket {
                series_id,
                series_key: series_key.to_string(),
                window_start_ms: start,
                window_end_ms: end,
                count: 0,
                sum: 0.0,
                min: value,
                max: value,
                late_count: 0,
                state: WindowState::Open,
            });
        entry.count += 1;
        entry.sum += value;
        if value < entry.min {
            entry.min = value;
        }
        if value > entry.max {
            entry.max = value;
        }
        if is_late {
            entry.late_count += 1;
        }

        // Evict oldest windows when over capacity to keep memory bounded.
        while self.windows.len() > self.max_windows {
            if let Some(first_key) = self.windows.keys().next().copied() {
                self.windows.remove(&first_key);
            } else {
                break;
            }
        }
    }

    /// Advances window lifecycle transitions based on the global watermark.
    pub fn advance_watermark(&mut self, global_wm_ms: i64) {
        for bucket in self.windows.values_mut() {
            if global_wm_ms >= bucket.window_end_ms.saturating_add(self.grace_ms) {
                bucket.state = WindowState::Sealed;
            } else if global_wm_ms >= bucket.window_end_ms && bucket.state == WindowState::Open {
                bucket.state = WindowState::Fired;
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
        self.windows.values().rev().take(limit).cloned().collect()
    }

    pub fn recent_late_events(&self, limit: usize) -> Vec<LateEventRecord> {
        self.side_output.iter().rev().take(limit).cloned().collect()
    }

    pub fn active_window_count(&self) -> usize {
        self.windows.len()
    }

    pub fn side_output_len(&self) -> usize {
        self.side_output.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transitions_open_fired_sealed_correctly() {
        let mut eng = WindowEngine::new(10_000, 5_000, 64, 16);
        eng.add_sample(1, "cpu", 12_000, 10.0, false);
        eng.add_sample(1, "cpu", 14_000, 20.0, false);
        assert_eq!(eng.recent_windows(1)[0].state, WindowState::Open);

        eng.advance_watermark(20_000);
        assert_eq!(eng.recent_windows(1)[0].state, WindowState::Fired);

        eng.advance_watermark(25_000);
        assert_eq!(eng.recent_windows(1)[0].state, WindowState::Sealed);
        assert_eq!(eng.recent_windows(1)[0].mean(), 15.0);
    }
}

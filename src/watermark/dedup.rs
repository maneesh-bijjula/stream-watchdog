//! Bounded `(series_id, ts_ms)` duplicate/retry suppressor.

use crate::core::hash::hash_series_ts;
use std::collections::HashSet;
use std::collections::VecDeque;

/// Fixed-capacity FIFO-evicting set preventing HTTP batch retries from
/// double-counting window sums or inflating chunk storage.
#[derive(Debug)]
pub struct DedupRing {
    cap: usize,
    order: VecDeque<u64>,
    seen: HashSet<u64>,
}

impl DedupRing {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            order: VecDeque::with_capacity(cap.min(4096)),
            seen: HashSet::with_capacity(cap.min(4096)),
        }
    }

    /// Returns `true` if `(series_id, ts_ms)` was already seen in the ring.
    pub fn check_and_insert(&mut self, series_id: u64, ts_ms: i64) -> bool {
        if self.cap == 0 {
            return false;
        }
        let key = hash_series_ts(series_id, ts_ms);
        if self.seen.contains(&key) {
            return true;
        }
        if self.order.len() >= self.cap {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
        self.seen.insert(key);
        self.order.push_back(key);
        false
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suppresses_duplicates_and_evicts_oldest() {
        let mut ring = DedupRing::new(2);
        assert!(!ring.check_and_insert(1, 100));
        assert!(ring.check_and_insert(1, 100));
        assert!(!ring.check_and_insert(1, 200));
        assert!(!ring.check_and_insert(1, 300)); // evicts (1, 100)
        assert!(!ring.check_and_insert(1, 100));
    }
}

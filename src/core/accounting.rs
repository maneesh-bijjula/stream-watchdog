//! Atomic Conservation-of-Samples accounting invariant.
//!
//! Every sample entering the engine is counted in `ingested` and assigned
//! to exactly one terminal outcome bucket, guaranteeing:
//!
//! `ingested == accepted + rolled_up + side_output + late_dropped + shed + quarantined + deduped + invalid`
//! (`drift == 0`).

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct Accounting {
    ingested: AtomicU64,
    accepted: AtomicU64,
    rolled_up: AtomicU64,
    side_output: AtomicU64,
    late_dropped: AtomicU64,
    shed: AtomicU64,
    quarantined: AtomicU64,
    deduped: AtomicU64,
    invalid: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Accepted,
    RolledUp,
    SideOutput,
    LateDropped,
    Shed,
    Quarantined,
    Deduped,
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountingSnapshot {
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
}

impl Accounting {
    pub fn record(&self, outcome: Outcome) {
        match outcome {
            Outcome::Accepted => self.accepted.fetch_add(1, Ordering::Relaxed),
            Outcome::RolledUp => self.rolled_up.fetch_add(1, Ordering::Relaxed),
            Outcome::SideOutput => self.side_output.fetch_add(1, Ordering::Relaxed),
            Outcome::LateDropped => self.late_dropped.fetch_add(1, Ordering::Relaxed),
            Outcome::Shed => self.shed.fetch_add(1, Ordering::Relaxed),
            Outcome::Quarantined => self.quarantined.fetch_add(1, Ordering::Relaxed),
            Outcome::Deduped => self.deduped.fetch_add(1, Ordering::Relaxed),
            Outcome::Invalid => self.invalid.fetch_add(1, Ordering::Relaxed),
        };
        // Increment ingested AFTER the outcome bucket so a concurrent snapshot
        // cannot observe positive silent-drop drift (only brief -1 during an in-flight call).
        self.ingested.fetch_add(1, Ordering::Release);
    }

    pub fn snapshot(&self) -> AccountingSnapshot {
        // Read ingested first (Acquire) so every sample included in `ingested`
        // already updated its outcome bucket above.
        let ingested = self.ingested.load(Ordering::Acquire);
        let accepted = self.accepted.load(Ordering::Relaxed);
        let rolled_up = self.rolled_up.load(Ordering::Relaxed);
        let side_output = self.side_output.load(Ordering::Relaxed);
        let late_dropped = self.late_dropped.load(Ordering::Relaxed);
        let shed = self.shed.load(Ordering::Relaxed);
        let quarantined = self.quarantined.load(Ordering::Relaxed);
        let deduped = self.deduped.load(Ordering::Relaxed);
        let invalid = self.invalid.load(Ordering::Relaxed);

        let accounted = accepted
            .saturating_add(rolled_up)
            .saturating_add(side_output)
            .saturating_add(late_dropped)
            .saturating_add(shed)
            .saturating_add(quarantined)
            .saturating_add(deduped)
            .saturating_add(invalid);

        let drift =
            (ingested as i128 - accounted as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        AccountingSnapshot {
            ingested,
            accepted,
            rolled_up,
            side_output,
            late_dropped,
            shed,
            quarantined,
            deduped,
            invalid,
            drift,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invariant_holds_across_all_outcomes() {
        let acct = Accounting::default();
        acct.record(Outcome::Accepted);
        acct.record(Outcome::Accepted);
        acct.record(Outcome::SideOutput);
        acct.record(Outcome::LateDropped);
        acct.record(Outcome::Deduped);
        acct.record(Outcome::Quarantined);
        acct.record(Outcome::Invalid);

        let snap = acct.snapshot();
        assert_eq!(snap.ingested, 7);
        assert_eq!(snap.drift, 0);
    }
}

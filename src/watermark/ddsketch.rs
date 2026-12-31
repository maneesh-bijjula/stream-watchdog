//! Clean-room DDSketch (Masson et al., VLDB 2019) for mergeable relative-error
//! quantile estimation (`p50`, `p95`, `p99`) inside event-time windows.

use std::collections::BTreeMap;

/// Relative-accuracy quantile sketch with bounded bucket count.
#[derive(Debug, Clone)]
pub struct DdSketch {
    alpha: f64,
    gamma: f64,
    inv_ln_gamma: f64,
    min_indexable: f64,
    max_bins: usize,
    pos_bins: BTreeMap<i32, u64>,
    neg_bins: BTreeMap<i32, u64>,
    zero_count: u64,
    total_count: u64,
}

impl Default for DdSketch {
    fn default() -> Self {
        Self::new(0.02, 256)
    }
}

impl DdSketch {
    pub fn new(alpha: f64, max_bins: usize) -> Self {
        let a = alpha.clamp(0.005, 0.25);
        let gamma = (1.0 + a) / (1.0 - a);
        Self {
            alpha: a,
            gamma,
            inv_ln_gamma: 1.0 / gamma.ln(),
            min_indexable: 1e-9,
            max_bins: max_bins.max(32),
            pos_bins: BTreeMap::new(),
            neg_bins: BTreeMap::new(),
            zero_count: 0,
            total_count: 0,
        }
    }

    pub fn add(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.total_count += 1;
        if value > self.min_indexable {
            let idx = self.key(value);
            *self.pos_bins.entry(idx).or_insert(0) += 1;
            if self.pos_bins.len() > self.max_bins {
                collapse_lowest(&mut self.pos_bins);
            }
        } else if value < -self.min_indexable {
            let idx = self.key(-value);
            *self.neg_bins.entry(idx).or_insert(0) += 1;
            if self.neg_bins.len() > self.max_bins {
                collapse_lowest(&mut self.neg_bins);
            }
        } else {
            self.zero_count += 1;
        }
    }

    pub fn quantile(&self, q: f64) -> Option<f64> {
        if self.total_count == 0 {
            return None;
        }
        let q = q.clamp(0.0, 1.0);
        let rank = q * ((self.total_count - 1) as f64);
        let mut seen = 0u64;

        // Negative values stored largest-magnitude first so iterate reversed.
        for (&idx, &cnt) in self.neg_bins.iter().rev() {
            seen += cnt;
            if (seen as f64) > rank {
                return Some(-self.bucket_value(idx));
            }
        }

        seen += self.zero_count;
        if (seen as f64) > rank {
            return Some(0.0);
        }

        for (&idx, &cnt) in &self.pos_bins {
            seen += cnt;
            if (seen as f64) > rank {
                return Some(self.bucket_value(idx));
            }
        }

        self.pos_bins
            .keys()
            .next_back()
            .map(|&idx| self.bucket_value(idx))
            .or(Some(0.0))
    }

    pub fn merge(&mut self, other: &DdSketch) {
        self.total_count += other.total_count;
        self.zero_count += other.zero_count;
        for (&idx, &cnt) in &other.pos_bins {
            *self.pos_bins.entry(idx).or_insert(0) += cnt;
        }
        for (&idx, &cnt) in &other.neg_bins {
            *self.neg_bins.entry(idx).or_insert(0) += cnt;
        }
        while self.pos_bins.len() > self.max_bins {
            collapse_lowest(&mut self.pos_bins);
        }
        while self.neg_bins.len() > self.max_bins {
            collapse_lowest(&mut self.neg_bins);
        }
    }

    pub fn alpha(&self) -> f64 {
        self.alpha
    }

    #[inline]
    fn key(&self, v: f64) -> i32 {
        (v.ln() * self.inv_ln_gamma).ceil() as i32
    }

    #[inline]
    fn bucket_value(&self, idx: i32) -> f64 {
        (2.0 * self.gamma.powi(idx)) / (self.gamma + 1.0)
    }
}

fn collapse_lowest(bins: &mut BTreeMap<i32, u64>) {
    let first = bins.keys().next().copied();
    let second = bins.keys().nth(1).copied();
    if let (Some(k1), Some(k2)) = (first, second) {
        if let Some(c1) = bins.remove(&k1) {
            *bins.entry(k2).or_insert(0) += c1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimates_quantiles_within_relative_accuracy_bound() {
        let mut sk = DdSketch::new(0.02, 256);
        for v in 1..=1000 {
            sk.add(v as f64);
        }
        let p50 = sk.quantile(0.50).unwrap();
        let p95 = sk.quantile(0.95).unwrap();
        let p99 = sk.quantile(0.99).unwrap();
        assert!((p50 - 500.0).abs() / 500.0 <= 0.04, "p50={p50}");
        assert!((p95 - 950.0).abs() / 950.0 <= 0.04, "p95={p95}");
        assert!((p99 - 990.0).abs() / 990.0 <= 0.04, "p99={p99}");
    }

    #[test]
    fn supports_negative_and_zero_values() {
        let mut sk = DdSketch::new(0.02, 128);
        for v in [-100.0, -50.0, 0.0, 50.0, 100.0] {
            sk.add(v);
        }
        assert_eq!(sk.quantile(0.5), Some(0.0));
        assert!(sk.quantile(0.0).unwrap() < -90.0);
        assert!(sk.quantile(1.0).unwrap() > 90.0);
    }
}

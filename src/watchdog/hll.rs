//! Clean-room HyperLogLog cardinality sketch with small-range linear counting.

use crate::core::hash::mix64;

/// HyperLogLog probabilistic distinct-element estimator with configurable
/// precision `p` in `6..=14` (`m = 2^p` 1-byte registers).
#[derive(Debug, Clone)]
pub struct Hll {
    precision: u8,
    registers: Vec<u8>,
}

impl Hll {
    pub fn new(precision: u8) -> Self {
        let p = precision.clamp(6, 14);
        let m = 1usize << p;
        Self {
            precision: p,
            registers: vec![0u8; m],
        }
    }

    #[inline]
    pub fn precision(&self) -> u8 {
        self.precision
    }

    #[inline]
    pub fn memory_bytes(&self) -> usize {
        self.registers.len()
    }

    /// Inserts an already-hashed 64-bit value (passed through SplitMix64 for uniformity).
    #[inline]
    pub fn insert_hash(&mut self, raw_hash: u64) {
        let h = mix64(raw_hash);
        let p = self.precision;
        let idx = (h >> (64 - p)) as usize;
        let remainder = h << p;
        let max_bits = 64u8 - p;
        let rho = (remainder.leading_zeros() as u8).min(max_bits) + 1;
        if rho > self.registers[idx] {
            self.registers[idx] = rho;
        }
    }

    /// Returns the estimated distinct element count.
    pub fn estimate(&self) -> f64 {
        let m = self.registers.len() as f64;
        let alpha = match self.registers.len() {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m),
        };

        let mut inv_sum = 0.0f64;
        let mut zeros = 0usize;
        for &r in &self.registers {
            if r == 0 {
                zeros += 1;
            }
            inv_sum += 2.0f64.powi(-i32::from(r));
        }

        let raw = alpha * m * m / inv_sum;
        // Small-range correction via linear counting (Flajolet et al. 2007).
        if raw <= 2.5 * m && zeros > 0 {
            m * (m / (zeros as f64)).ln()
        } else {
            raw
        }
    }

    pub fn merge(&mut self, other: &Hll) -> Result<(), String> {
        if self.precision != other.precision {
            return Err(format!(
                "cannot merge HLL precisions {} and {}",
                self.precision, other.precision
            ));
        }
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
        Ok(())
    }

    pub fn reset(&mut self) {
        self.registers.fill(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::hash::hash_bytes;

    #[test]
    fn estimates_distinct_cardinality_within_expected_error() {
        let mut hll = Hll::new(12); // 4096 registers (~1.6% std error)
        let n = 20_000usize;
        for i in 0..n {
            hll.insert_hash(hash_bytes(format!("user_{i}").as_bytes()));
        }
        // Re-inserting duplicates must not inflate the estimate.
        for i in 0..1_000 {
            hll.insert_hash(hash_bytes(format!("user_{i}").as_bytes()));
        }
        let est = hll.estimate();
        let rel_err = (est - n as f64).abs() / (n as f64);
        assert!(
            rel_err < 0.06,
            "HLL estimate {est} deviated {:.2}% from {n}",
            rel_err * 100.0
        );
    }

    #[test]
    fn small_range_linear_counting_is_accurate() {
        let mut hll = Hll::new(10);
        for i in 0..50usize {
            hll.insert_hash(i as u64 + 1);
        }
        let est = hll.estimate();
        assert!((est - 50.0).abs() < 6.0, "got {est}");
    }
}

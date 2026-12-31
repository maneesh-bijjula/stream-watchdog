//! MSB-first zero-`unsafe` bit writer and bounds-checked bit reader.

/// Appends arbitrary bit widths (1..=64) in MSB-first order.
#[derive(Debug, Clone, Default)]
pub struct BitWriter {
    bytes: Vec<u8>,
    bit_len: usize,
}

impl BitWriter {
    pub fn with_capacity_bytes(cap: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(cap),
            bit_len: 0,
        }
    }

    #[inline]
    pub fn bit_len(&self) -> usize {
        self.bit_len
    }

    #[inline]
    pub fn write_bit(&mut self, bit: bool) {
        let byte_idx = self.bit_len / 8;
        let bit_offset = self.bit_len % 8;
        if bit_offset == 0 {
            self.bytes.push(0);
        }
        if bit {
            self.bytes[byte_idx] |= 1u8 << (7 - bit_offset);
        }
        self.bit_len += 1;
    }

    /// Writes the lowest `nbits` (1..=64) of `value`, most significant bit first.
    #[inline]
    pub fn write_bits(&mut self, value: u64, nbits: u8) {
        debug_assert!((1..=64).contains(&nbits));
        let mut remaining = nbits;
        let mut shifted = if nbits == 64 {
            value
        } else {
            value & ((1u64 << nbits) - 1)
        };
        while remaining > 0 {
            let bit_offset = self.bit_len % 8;
            let free = (8 - bit_offset) as u8;
            let take = remaining.min(free);
            if bit_offset == 0 {
                self.bytes.push(0);
            }
            let shift_down = remaining - take;
            let chunk = ((shifted >> shift_down) & ((1u64 << take) - 1)) as u8;
            let byte_idx = self.bit_len / 8;
            self.bytes[byte_idx] |= chunk << (free - take);
            self.bit_len += usize::from(take);
            remaining -= take;
            if remaining > 0 {
                shifted &= (1u64 << remaining) - 1;
            }
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Bounds-checked MSB-first bit reader limited to `total_bits`.
#[derive(Debug, Clone)]
pub struct BitReader<'a> {
    bytes: &'a [u8],
    bit_pos: usize,
    total_bits: usize,
}

impl<'a> BitReader<'a> {
    pub fn new(bytes: &'a [u8], total_bits: usize) -> Result<Self, String> {
        let max_bits = bytes.len().saturating_mul(8);
        if total_bits > max_bits {
            return Err(format!(
                "bit length {total_bits} exceeds buffer capacity {max_bits}"
            ));
        }
        Ok(Self {
            bytes,
            bit_pos: 0,
            total_bits,
        })
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.total_bits.saturating_sub(self.bit_pos)
    }

    #[inline]
    pub fn read_bit(&mut self) -> Result<bool, String> {
        if self.bit_pos >= self.total_bits {
            return Err("unexpected EOF while reading bit".to_string());
        }
        let byte = self.bytes[self.bit_pos / 8];
        let bit_offset = self.bit_pos % 8;
        self.bit_pos += 1;
        Ok(((byte >> (7 - bit_offset)) & 1) != 0)
    }

    /// Reads `nbits` (1..=64) in MSB-first order.
    #[inline]
    pub fn read_bits(&mut self, nbits: u8) -> Result<u64, String> {
        if !(1..=64).contains(&nbits) {
            return Err(format!("invalid bit width {nbits}"));
        }
        if self.bit_pos.saturating_add(usize::from(nbits)) > self.total_bits {
            return Err(format!(
                "unexpected EOF reading {nbits} bits at bit offset {}",
                self.bit_pos
            ));
        }
        let mut out = 0u64;
        let mut remaining = nbits;
        while remaining > 0 {
            let byte_idx = self.bit_pos / 8;
            let bit_offset = self.bit_pos % 8;
            let avail = (8 - bit_offset) as u8;
            let take = remaining.min(avail);
            let mask = ((1u16 << take) - 1) as u8;
            let chunk = (self.bytes[byte_idx] >> (avail - take)) & mask;
            out = (out << take) | u64::from(chunk);
            self.bit_pos += usize::from(take);
            remaining -= take;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_mixed_bit_widths() {
        let mut w = BitWriter::new_default();
        let items: &[(u64, u8)] = &[
            (1, 1),
            (0, 1),
            (0x5a, 7),
            (0x1ff, 9),
            (0xabc, 12),
            (0xdead_beef, 32),
            (0x0123_4567_89ab_cdef, 64),
        ];
        for &(val, bits) in items {
            w.write_bits(val, bits);
        }
        let bit_len = w.bit_len();
        let bytes = w.into_bytes();
        let mut r = BitReader::new(&bytes, bit_len).unwrap();
        for &(expected, bits) in items {
            assert_eq!(r.read_bits(bits).unwrap(), expected);
        }
        assert_eq!(r.remaining(), 0);
        assert!(r.read_bit().is_err());
    }

    impl BitWriter {
        fn new_default() -> Self {
            Self::default()
        }
    }
}

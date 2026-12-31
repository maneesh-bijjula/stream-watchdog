//! Clean-room Castagnoli CRC32C (`0x82F6_3B78` reflected polynomial).

const CRC32C_POLY_REFLECTED: u32 = 0x82F6_3B78;

const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ CRC32C_POLY_REFLECTED;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC32C_TABLE: [u32; 256] = build_table();

/// Computes the CRC32C checksum over `data`.
#[inline]
pub fn checksum(data: &[u8]) -> u32 {
    update(!0u32, data) ^ !0u32
}

/// Incrementally updates a running (inverted) CRC32C state.
#[inline]
pub fn update(mut crc: u32, data: &[u8]) -> u32 {
    for &b in data {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[idx];
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_rfc3720_check_vector() {
        assert_eq!(checksum(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn incremental_matches_oneshot() {
        let full = checksum(b"stream-watchdog-crc32c");
        let part = update(update(!0u32, b"stream-watchdog-"), b"crc32c") ^ !0u32;
        assert_eq!(full, part);
    }
}

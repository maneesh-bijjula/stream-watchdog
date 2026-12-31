//! Clean-room Gorilla delta-of-delta timestamp + IEEE-754 XOR float codec
//! with delta-only baseline comparison, CRC32C integrity, zone maps, and
//! bit-level X-Ray diagnostics.

use crate::core::crc32c;
use crate::gorilla::bitstream::{BitReader, BitWriter};
use crate::gorilla::chimp::chimp_encoded_bytes;

/// Single `(timestamp_ms, value)` sample.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub ts_ms: i64,
    pub value: f64,
}

/// Exact bit-bucket histogram across samples in a compressed chunk.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitHistogram {
    pub dod_raw_first: u32,
    pub dod_zero: u32,
    pub dod_7b: u32,
    pub dod_9b: u32,
    pub dod_12b: u32,
    pub dod_32b: u32,
    pub dod_64b: u32,
    pub xor_raw_first: u32,
    pub xor_zero: u32,
    pub xor_reuse: u32,
    pub xor_new: u32,
}

/// Per-chunk summary metadata used for zone-map pruning and compression telemetry.
#[derive(Debug, Clone)]
pub struct ZoneMap {
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_val: f64,
    pub max_val: f64,
    pub sum: f64,
    pub count: u32,
}

/// Immutable Gorilla-compressed time-series chunk.
#[derive(Debug, Clone)]
pub struct GorillaChunk {
    pub payload: Vec<u8>,
    pub bit_len: usize,
    pub sample_count: u32,
    pub crc32c: u32,
    pub zone: ZoneMap,
    pub histogram: BitHistogram,
    pub raw_bytes: usize,
    pub delta_only_bytes: usize,
    /// Compressed byte size if encoded in arrival (possibly out-of-order) sequence.
    pub unsorted_gorilla_bytes: usize,
    /// Head-to-head byte size of clean-room Chimp-style trailing-zero-aware XOR coding.
    pub chimp_bytes: usize,
}

impl GorillaChunk {
    #[inline]
    pub fn compressed_bytes(&self) -> usize {
        self.payload.len()
    }

    #[inline]
    pub fn codec_winner(&self) -> &'static str {
        let g = self.payload.len();
        if self.chimp_bytes > 0 && self.chimp_bytes < g {
            "chimp"
        } else if g < self.chimp_bytes || self.chimp_bytes == 0 {
            "gorilla"
        } else {
            "tie"
        }
    }

    #[inline]
    pub fn bytes_per_sample(&self) -> f64 {
        if self.sample_count == 0 {
            0.0
        } else {
            self.payload.len() as f64 / f64::from(self.sample_count)
        }
    }

    #[inline]
    pub fn ratio_vs_raw(&self) -> f64 {
        if self.payload.is_empty() {
            0.0
        } else {
            self.raw_bytes as f64 / self.payload.len() as f64
        }
    }

    /// Verifies CRC32C checksum over the compressed bitstream.
    pub fn verify_crc(&self) -> Result<(), String> {
        let actual = crc32c::checksum(&self.payload);
        if actual != self.crc32c {
            return Err(format!(
                "CRC32C mismatch: expected 0x{:08x}, got 0x{:08x}",
                self.crc32c, actual
            ));
        }
        Ok(())
    }
}

/// Per-sample forensic bit trace produced for `/v1/chunks/{id}/xray`.
#[derive(Debug, Clone)]
pub struct SampleXray {
    pub index: usize,
    pub ts_ms: i64,
    pub value: f64,
    pub dod_ms: i64,
    pub dod_bucket: &'static str,
    pub dod_bits: u8,
    pub xor_hex: String,
    pub xor_bucket: &'static str,
    pub xor_leading: u8,
    pub xor_trailing: u8,
    pub xor_meaningful_bits: u8,
    pub xor_bits: u8,
    pub total_bits: u8,
}

#[derive(Debug, Clone)]
pub struct ChunkXray {
    pub samples: Vec<SampleXray>,
    pub round_trip_exact: bool,
    pub max_ulp_diff: u64,
}

/// Encodes `samples` into a Gorilla chunk.
///
/// `unsorted_penalty_bytes` optionally records the byte size had the same
/// samples been encoded prior to OOO hot-head reordering.
pub fn encode_chunk(
    samples: &[Sample],
    unsorted_penalty_bytes: Option<usize>,
) -> Result<GorillaChunk, String> {
    if samples.is_empty() {
        return Err("cannot encode empty sample slice".to_string());
    }

    let (payload, bit_len, histogram) = encode_raw(samples, None);
    let crc = crc32c::checksum(&payload);

    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut min_val = f64::INFINITY;
    let mut max_val = f64::NEG_INFINITY;
    let mut sum = 0.0f64;

    for s in samples {
        min_ts = min_ts.min(s.ts_ms);
        max_ts = max_ts.max(s.ts_ms);
        if s.value < min_val {
            min_val = s.value;
        }
        if s.value > max_val {
            max_val = s.value;
        }
        sum += s.value;
    }

    let raw_bytes = samples.len().saturating_mul(16);
    let delta_only_bytes = estimate_delta_only_bytes(samples);
    let unsorted_gorilla_bytes = unsorted_penalty_bytes.unwrap_or(payload.len());
    let chimp_bytes = chimp_encoded_bytes(samples);

    Ok(GorillaChunk {
        payload,
        bit_len,
        sample_count: samples.len() as u32,
        crc32c: crc,
        zone: ZoneMap {
            min_ts,
            max_ts,
            min_val,
            max_val,
            sum,
            count: samples.len() as u32,
        },
        histogram,
        raw_bytes,
        delta_only_bytes,
        unsorted_gorilla_bytes,
        chimp_bytes,
    })
}

/// Encodes samples without metadata overhead (used to measure OOO penalty too).
pub fn encode_size_only(samples: &[Sample]) -> usize {
    if samples.is_empty() {
        return 0;
    }
    let (payload, _, _) = encode_raw(samples, None);
    payload.len()
}

fn encode_raw(
    samples: &[Sample],
    mut xray_out: Option<&mut Vec<SampleXray>>,
) -> (Vec<u8>, usize, BitHistogram) {
    let mut writer = BitWriter::with_capacity_bytes(samples.len() * 2 + 16);
    let mut hist = BitHistogram::default();

    let first = samples[0];
    writer.write_bits(first.ts_ms as u64, 64);
    let mut prev_ts = first.ts_ms;
    let mut prev_delta: i64 = 0;

    let mut prev_val_bits = first.value.to_bits();
    writer.write_bits(prev_val_bits, 64);
    let mut prev_leading: u32 = u32::MAX;
    let mut prev_trailing: u32 = 0;

    hist.dod_raw_first += 1;
    hist.xor_raw_first += 1;

    if let Some(trace) = xray_out.as_deref_mut() {
        trace.push(SampleXray {
            index: 0,
            ts_ms: first.ts_ms,
            value: first.value,
            dod_ms: 0,
            dod_bucket: "raw64",
            dod_bits: 64,
            xor_hex: format!("{:016x}", prev_val_bits),
            xor_bucket: "raw64",
            xor_leading: 0,
            xor_trailing: 0,
            xor_meaningful_bits: 64,
            xor_bits: 64,
            total_bits: 128,
        });
    }

    for (idx, s) in samples.iter().enumerate().skip(1) {
        let delta = s.ts_ms.wrapping_sub(prev_ts);
        let (dod, dod_bucket, dod_bits) = if idx == 1 {
            writer.write_bits(delta as u64, 64);
            hist.dod_raw_first += 1;
            (delta, "raw64", 64u8)
        } else {
            let dod = delta.wrapping_sub(prev_delta);
            if dod == 0 {
                writer.write_bit(false);
                hist.dod_zero += 1;
                (dod, "d=0", 1u8)
            } else if (-63..=64).contains(&dod) {
                writer.write_bits(0b10, 2);
                writer.write_bits((dod + 63) as u64, 7);
                hist.dod_7b += 1;
                (dod, "[-63,64]", 9u8)
            } else if (-255..=256).contains(&dod) {
                writer.write_bits(0b110, 3);
                writer.write_bits((dod + 255) as u64, 9);
                hist.dod_9b += 1;
                (dod, "[-255,256]", 12u8)
            } else if (-2047..=2048).contains(&dod) {
                writer.write_bits(0b1110, 4);
                writer.write_bits((dod + 2047) as u64, 12);
                hist.dod_12b += 1;
                (dod, "[-2047,2048]", 16u8)
            } else if (i32::MIN as i64..=i32::MAX as i64).contains(&dod) {
                writer.write_bits(0b11110, 5);
                writer.write_bits((dod as i32 as u32) as u64, 32);
                hist.dod_32b += 1;
                (dod, "i32", 37u8)
            } else {
                writer.write_bits(0b11111, 5);
                writer.write_bits(dod as u64, 64);
                hist.dod_64b += 1;
                (dod, "i64", 69u8)
            }
        };
        prev_ts = s.ts_ms;
        prev_delta = delta;

        let bits = s.value.to_bits();
        let xor = bits ^ prev_val_bits;
        let (xor_bucket, xor_leading, xor_trailing, xor_meaningful_bits, xor_bits) = if xor == 0 {
            writer.write_bit(false);
            hist.xor_zero += 1;
            ("xor=0", 64u8, 0u8, 0u8, 1u8)
        } else {
            writer.write_bit(true);
            let leading = xor.leading_zeros();
            let trailing = xor.trailing_zeros();
            if prev_leading != u32::MAX && leading >= prev_leading && trailing >= prev_trailing {
                let meaningful_len = (64 - prev_leading - prev_trailing) as u8;
                writer.write_bit(false);
                writer.write_bits(xor >> prev_trailing, meaningful_len);
                hist.xor_reuse += 1;
                (
                    "reuse",
                    prev_leading as u8,
                    prev_trailing as u8,
                    meaningful_len,
                    2 + meaningful_len,
                )
            } else {
                // Clamp leading zeros to 31 (5-bit window invariant); any extra leading
                // zeros remain part of the meaningful slice so decoder math stays exact.
                let stored_leading = leading.min(31);
                let meaningful_len = (64 - stored_leading - trailing) as u8;
                writer.write_bit(true);
                writer.write_bits(u64::from(stored_leading), 5);
                writer.write_bits(u64::from(meaningful_len - 1), 6);
                writer.write_bits(xor >> trailing, meaningful_len);
                prev_leading = stored_leading;
                prev_trailing = trailing;
                hist.xor_new += 1;
                (
                    "new_win",
                    stored_leading as u8,
                    trailing as u8,
                    meaningful_len,
                    13 + meaningful_len,
                )
            }
        };
        prev_val_bits = bits;

        if let Some(trace) = xray_out.as_deref_mut() {
            trace.push(SampleXray {
                index: idx,
                ts_ms: s.ts_ms,
                value: s.value,
                dod_ms: dod,
                dod_bucket,
                dod_bits,
                xor_hex: format!("{:016x}", xor),
                xor_bucket,
                xor_leading,
                xor_trailing,
                xor_meaningful_bits,
                xor_bits,
                total_bits: dod_bits.saturating_add(xor_bits),
            });
        }
    }

    let bit_len = writer.bit_len();
    (writer.into_bytes(), bit_len, hist)
}

/// Decodes a Gorilla chunk after verifying its CRC32C checksum.
pub fn decode_chunk(chunk: &GorillaChunk) -> Result<Vec<Sample>, String> {
    chunk.verify_crc()?;
    decode_raw(&chunk.payload, chunk.bit_len, chunk.sample_count as usize)
}

/// Decodes raw payload bytes without CRC verification (used in fault/corruption tests).
pub fn decode_raw(
    payload: &[u8],
    bit_len: usize,
    sample_count: usize,
) -> Result<Vec<Sample>, String> {
    if sample_count == 0 {
        return Ok(Vec::new());
    }
    let mut reader = BitReader::new(payload, bit_len)?;
    let mut out = Vec::with_capacity(sample_count);

    let first_ts = reader.read_bits(64)? as i64;
    let first_val_bits = reader.read_bits(64)?;
    out.push(Sample {
        ts_ms: first_ts,
        value: f64::from_bits(first_val_bits),
    });

    let mut prev_ts = first_ts;
    let mut prev_delta: i64 = 0;
    let mut prev_val_bits = first_val_bits;
    let mut prev_leading: u32 = u32::MAX;
    let mut prev_trailing: u32 = 0;

    for idx in 1..sample_count {
        let delta = if idx == 1 {
            reader.read_bits(64)? as i64
        } else {
            let dod = if !reader.read_bit()? {
                0i64
            } else if !reader.read_bit()? {
                (reader.read_bits(7)? as i64) - 63
            } else if !reader.read_bit()? {
                (reader.read_bits(9)? as i64) - 255
            } else if !reader.read_bit()? {
                (reader.read_bits(12)? as i64) - 2047
            } else if !reader.read_bit()? {
                (reader.read_bits(32)? as u32) as i32 as i64
            } else {
                reader.read_bits(64)? as i64
            };
            prev_delta.wrapping_add(dod)
        };
        let ts_ms = prev_ts.wrapping_add(delta);
        prev_ts = ts_ms;
        prev_delta = delta;

        let val_bits = if !reader.read_bit()? {
            prev_val_bits
        } else {
            let (_leading, trailing, meaningful_len) = if !reader.read_bit()? {
                if prev_leading == u32::MAX {
                    return Err(
                        "corrupt Gorilla stream: XOR reuse before initial window".to_string()
                    );
                }
                let len = 64u32
                    .checked_sub(prev_leading)
                    .and_then(|v| v.checked_sub(prev_trailing))
                    .ok_or_else(|| "corrupt Gorilla stream: invalid reused window".to_string())?;
                (prev_leading, prev_trailing, len as u8)
            } else {
                let leading = reader.read_bits(5)? as u32;
                let len = (reader.read_bits(6)? as u32) + 1;
                if leading + len > 64 {
                    return Err(
                        "corrupt Gorilla stream: meaningful window exceeds 64 bits".to_string()
                    );
                }
                let trailing = 64 - leading - len;
                prev_leading = leading;
                prev_trailing = trailing;
                (leading, trailing, len as u8)
            };
            let meaningful = reader.read_bits(meaningful_len)?;
            prev_val_bits ^ (meaningful << trailing)
        };
        prev_val_bits = val_bits;

        out.push(Sample {
            ts_ms,
            value: f64::from_bits(val_bits),
        });
    }

    Ok(out)
}

/// Decodes a chunk and produces a per-sample bit-level X-Ray + `0 ULP` verification.
pub fn inspect_chunk_xray(chunk: &GorillaChunk) -> Result<ChunkXray, String> {
    let decoded = decode_chunk(chunk)?;
    let mut trace = Vec::with_capacity(decoded.len());
    let (reencoded, reencoded_bits, _) = encode_raw(&decoded, Some(&mut trace));
    let round_trip = decode_raw(&reencoded, reencoded_bits, decoded.len())?;

    let mut max_ulp_diff = 0u64;
    let mut exact = decoded.len() == round_trip.len()
        && reencoded == chunk.payload
        && reencoded_bits == chunk.bit_len;
    for (a, b) in decoded.iter().zip(round_trip.iter()) {
        if a.ts_ms != b.ts_ms || a.value.to_bits() != b.value.to_bits() {
            exact = false;
        }
        let ulp = a.value.to_bits().abs_diff(b.value.to_bits());
        max_ulp_diff = max_ulp_diff.max(ulp);
    }

    Ok(ChunkXray {
        samples: trace,
        round_trip_exact: exact,
        max_ulp_diff,
    })
}

/// Baseline byte size: 8-byte `t0` + ZigZag LEB128 delta timestamps + raw 8-byte `f64` values.
fn estimate_delta_only_bytes(samples: &[Sample]) -> usize {
    if samples.is_empty() {
        return 0;
    }
    let mut total = 8usize + 8usize; // t0 + v0
    let mut prev_ts = samples[0].ts_ms;
    for s in samples.iter().skip(1) {
        let delta = s.ts_ms.wrapping_sub(prev_ts);
        prev_ts = s.ts_ms;
        let zz = ((delta << 1) ^ (delta >> 63)) as u64;
        total += varint_len(zz) + 8;
    }
    total
}

#[inline]
fn varint_len(mut v: u64) -> usize {
    let mut n = 1usize;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_steady_metrics_with_high_compression() {
        let mut samples = Vec::with_capacity(256);
        let base = 1_767_139_200_000i64;
        for i in 0..256i64 {
            let val = if i % 4 == 0 {
                42.5
            } else {
                42.5 + ((i % 3) as f64) * 0.0
            };
            samples.push(Sample {
                ts_ms: base + i * 1_000,
                value: val,
            });
        }
        let chunk = encode_chunk(&samples, None).unwrap();
        let decoded = decode_chunk(&chunk).unwrap();
        assert_eq!(decoded.len(), samples.len());
        for (a, b) in samples.iter().zip(decoded.iter()) {
            assert_eq!(a.ts_ms, b.ts_ms);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
        assert!(
            chunk.bytes_per_sample() < 1.5,
            "got {} B/sample",
            chunk.bytes_per_sample()
        );
    }

    #[test]
    fn preserves_ieee754_edge_cases_bit_exact() {
        let samples = vec![
            Sample {
                ts_ms: 1000,
                value: 0.0,
            },
            Sample {
                ts_ms: 2000,
                value: -0.0,
            },
            Sample {
                ts_ms: 3000,
                value: f64::from_bits(1),
            }, // smallest subnormal
            Sample {
                ts_ms: 4000,
                value: f64::MAX,
            },
            Sample {
                ts_ms: 5000,
                value: f64::MIN,
            },
            Sample {
                ts_ms: 6000,
                value: f64::MIN_POSITIVE,
            },
            Sample {
                ts_ms: i64::MIN + 10,
                value: -1.234_567_890_123_456,
            },
            Sample {
                ts_ms: i64::MAX - 10,
                value: 1e-300,
            },
        ];
        let chunk = encode_chunk(&samples, None).unwrap();
        let decoded = decode_chunk(&chunk).unwrap();
        for (a, b) in samples.iter().zip(decoded.iter()) {
            assert_eq!(a.ts_ms, b.ts_ms);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
        let xray = inspect_chunk_xray(&chunk).unwrap();
        assert!(xray.round_trip_exact);
        assert_eq!(xray.max_ulp_diff, 0);
    }

    #[test]
    fn detects_crc_corruption_and_handles_truncated_bits() {
        let samples: Vec<Sample> = (0..16)
            .map(|i| Sample {
                ts_ms: 10_000 + i * 1_000,
                value: 10.0 + (i as f64) * 0.25,
            })
            .collect();
        let mut chunk = encode_chunk(&samples, None).unwrap();
        chunk.payload[0] ^= 0xFF;
        assert!(decode_chunk(&chunk).is_err());
        assert!(decode_raw(&chunk.payload[..2], 16, 16).is_err());
    }
}

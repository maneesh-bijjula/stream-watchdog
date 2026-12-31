//! Clean-room Chimp-style trailing-zero-aware XOR float codec (VLDB 2022)
//! raced head-to-head against Gorilla-2015 on identical sealed chunks.

use crate::gorilla::bitstream::{BitReader, BitWriter};
use crate::gorilla::codec::Sample;

/// Quantized leading-zero buckets (3 bits -> 8 buckets).
const LEAD_BUCKETS: [u8; 8] = [0, 8, 12, 16, 18, 20, 22, 24];
/// Minimum trailing zeros required to switch into centered-window mode (`01`).
const TRAILING_THRESHOLD: u32 = 6;

#[derive(Debug, Clone)]
pub struct ChimpEncoded {
    pub payload: Vec<u8>,
    pub bit_len: usize,
    pub sample_count: u32,
}

#[inline]
fn quantize_leading(leading: u32) -> (u8, u8) {
    let mut best_idx = 0u8;
    let mut best_val = 0u8;
    for (idx, &b) in LEAD_BUCKETS.iter().enumerate() {
        if u32::from(b) <= leading {
            best_idx = idx as u8;
            best_val = b;
        } else {
            break;
        }
    }
    (best_idx, best_val)
}

/// Encodes `samples` using Chimp-style value XOR coding (and identical DoD timestamps
/// to Gorilla so codec comparisons isolate float-encoding efficiency fairly).
pub fn encode_chimp(samples: &[Sample]) -> Result<ChimpEncoded, String> {
    if samples.is_empty() {
        return Err("cannot encode empty samples with Chimp".to_string());
    }
    let mut w = BitWriter::with_capacity_bytes(samples.len() * 2 + 16);
    let first = samples[0];
    w.write_bits(first.ts_ms as u64, 64);
    let mut prev_ts = first.ts_ms;
    let mut prev_delta: i64 = 0;

    let mut prev_bits = first.value.to_bits();
    w.write_bits(prev_bits, 64);
    let mut prev_lead_val: u8 = 255;

    for (idx, s) in samples.iter().enumerate().skip(1) {
        let delta = s.ts_ms.wrapping_sub(prev_ts);
        if idx == 1 {
            w.write_bits(delta as u64, 64);
        } else {
            let dod = delta.wrapping_sub(prev_delta);
            if dod == 0 {
                w.write_bit(false);
            } else if (-63..=64).contains(&dod) {
                w.write_bits(0b10, 2);
                w.write_bits((dod + 63) as u64, 7);
            } else if (-255..=256).contains(&dod) {
                w.write_bits(0b110, 3);
                w.write_bits((dod + 255) as u64, 9);
            } else if (-2047..=2048).contains(&dod) {
                w.write_bits(0b1110, 4);
                w.write_bits((dod + 2047) as u64, 12);
            } else if (i32::MIN as i64..=i32::MAX as i64).contains(&dod) {
                w.write_bits(0b11110, 5);
                w.write_bits((dod as i32 as u32) as u64, 32);
            } else {
                w.write_bits(0b11111, 5);
                w.write_bits(dod as u64, 64);
            }
        }
        prev_ts = s.ts_ms;
        prev_delta = delta;

        let bits = s.value.to_bits();
        let xor = bits ^ prev_bits;
        if xor == 0 {
            w.write_bits(0b00, 2);
        } else {
            let leading = xor.leading_zeros();
            let trailing = xor.trailing_zeros();
            let (lead_idx, lead_val) = quantize_leading(leading);
            if trailing > TRAILING_THRESHOLD {
                // Flag `01`: trailing-zero-aware centered window.
                let center_len = 64u8 - lead_val - trailing as u8;
                w.write_bits(0b01, 2);
                w.write_bits(u64::from(lead_idx), 3);
                w.write_bits(u64::from(center_len - 1), 6);
                w.write_bits(xor >> trailing, center_len);
                prev_lead_val = lead_val;
            } else if prev_lead_val == lead_val {
                // Flag `10`: reuse previous leading-zero bucket, zero header overhead.
                let significant = 64u8 - prev_lead_val;
                w.write_bits(0b10, 2);
                w.write_bits(xor, significant);
            } else {
                // Flag `11`: new quantized leading-zero bucket + trailing significant bits.
                let significant = 64u8 - lead_val;
                w.write_bits(0b11, 2);
                w.write_bits(u64::from(lead_idx), 3);
                w.write_bits(xor, significant);
                prev_lead_val = lead_val;
            }
        }
        prev_bits = bits;
    }

    let bit_len = w.bit_len();
    Ok(ChimpEncoded {
        payload: w.into_bytes(),
        bit_len,
        sample_count: samples.len() as u32,
    })
}

/// Computes only the compressed byte length for head-to-head codec racing.
pub fn chimp_encoded_bytes(samples: &[Sample]) -> usize {
    encode_chimp(samples).map(|e| e.payload.len()).unwrap_or(0)
}

pub fn decode_chimp(encoded: &ChimpEncoded) -> Result<Vec<Sample>, String> {
    if encoded.sample_count == 0 {
        return Ok(Vec::new());
    }
    let mut r = BitReader::new(&encoded.payload, encoded.bit_len)?;
    let mut out = Vec::with_capacity(encoded.sample_count as usize);

    let first_ts = r.read_bits(64)? as i64;
    let first_val_bits = r.read_bits(64)?;
    out.push(Sample {
        ts_ms: first_ts,
        value: f64::from_bits(first_val_bits),
    });

    let mut prev_ts = first_ts;
    let mut prev_delta: i64 = 0;
    let mut prev_bits = first_val_bits;
    let mut prev_lead_val: u8 = 255;

    for idx in 1..encoded.sample_count as usize {
        let delta = if idx == 1 {
            r.read_bits(64)? as i64
        } else {
            let dod = if !r.read_bit()? {
                0i64
            } else if !r.read_bit()? {
                (r.read_bits(7)? as i64) - 63
            } else if !r.read_bit()? {
                (r.read_bits(9)? as i64) - 255
            } else if !r.read_bit()? {
                (r.read_bits(12)? as i64) - 2047
            } else if !r.read_bit()? {
                (r.read_bits(32)? as u32) as i32 as i64
            } else {
                r.read_bits(64)? as i64
            };
            prev_delta.wrapping_add(dod)
        };
        let ts_ms = prev_ts.wrapping_add(delta);
        prev_ts = ts_ms;
        prev_delta = delta;

        let flag = r.read_bits(2)?;
        let val_bits = match flag {
            0b00 => prev_bits,
            0b01 => {
                let lead_idx = r.read_bits(3)? as usize;
                let lead_val = LEAD_BUCKETS[lead_idx];
                let center_len = (r.read_bits(6)? as u8) + 1;
                if lead_val + center_len > 64 {
                    return Err("corrupt Chimp stream: invalid centered window".to_string());
                }
                let trailing = 64 - lead_val - center_len;
                let center = r.read_bits(center_len)?;
                prev_lead_val = lead_val;
                prev_bits ^ (center << trailing)
            }
            0b10 => {
                if prev_lead_val == 255 {
                    return Err("corrupt Chimp stream: reuse before leading bucket".to_string());
                }
                let significant = 64 - prev_lead_val;
                let tail = r.read_bits(significant)?;
                prev_bits ^ tail
            }
            0b11 => {
                let lead_idx = r.read_bits(3)? as usize;
                let lead_val = LEAD_BUCKETS[lead_idx];
                let significant = 64 - lead_val;
                let tail = r.read_bits(significant)?;
                prev_lead_val = lead_val;
                prev_bits ^ tail
            }
            _ => unreachable!(),
        };
        prev_bits = val_bits;
        out.push(Sample {
            ts_ms,
            value: f64::from_bits(val_bits),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gorilla::codec::encode_chunk;

    #[test]
    fn round_trips_bit_exact_including_ieee754_edge_cases() {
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
            },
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
                value: 42.125,
            },
            Sample {
                ts_ms: 7000,
                value: 42.125,
            },
            Sample {
                ts_ms: 8000,
                value: 42.125_000_001,
            },
        ];
        let enc = encode_chimp(&samples).unwrap();
        let dec = decode_chimp(&enc).unwrap();
        assert_eq!(dec.len(), samples.len());
        for (a, b) in samples.iter().zip(dec.iter()) {
            assert_eq!(a.ts_ms, b.ts_ms);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
    }

    #[test]
    fn beats_or_matches_gorilla_on_noisy_floats() {
        let base = 1_767_139_200_000i64;
        let samples: Vec<Sample> = (0..1_000)
            .map(|i| Sample {
                ts_ms: base + i * 1_000,
                value: 100.0 + ((i as f64) * 0.137).sin() * std::f64::consts::PI,
            })
            .collect();
        let gorilla = encode_chunk(&samples, None).unwrap();
        let chimp = encode_chimp(&samples).unwrap();
        let dec = decode_chimp(&chimp).unwrap();
        assert_eq!(dec.len(), samples.len());
        assert!(
            chimp.payload.len() <= gorilla.compressed_bytes(),
            "expected Chimp ({}B) <= Gorilla ({}B) on noisy floats",
            chimp.payload.len(),
            gorilla.compressed_bytes()
        );
    }
}

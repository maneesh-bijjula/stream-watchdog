//! Per-series OOO hot-head staging buffer and sealed Gorilla chunk manager.
//!
//! Gorilla requires monotonically non-decreasing timestamps for optimal
//! delta-of-delta compression. The hot-head buffer absorbs bounded
//! out-of-order arrivals, records their arrival order to quantify the exact
//! unsorted-Gorilla penalty, sorts them on seal, and routes post-seal late
//! samples to a small overlay patch list merged lazily during range queries.

use crate::gorilla::codec::{encode_chunk, encode_size_only, GorillaChunk, Sample};

#[derive(Debug, Clone)]
pub struct SealedChunkRecord {
    pub chunk_id: u64,
    pub series_id: u64,
    pub series_key: String,
    pub metric: String,
    pub chunk: GorillaChunk,
}

#[derive(Debug)]
pub struct SeriesBuffer {
    pub series_id: u64,
    pub series_key: String,
    pub metric: String,
    /// Samples currently awaiting seal, kept in arrival order until sorted on seal.
    hot_head: Vec<Sample>,
    /// Post-seal late overlay samples with `ts_ms < last_sealed_max_ts`.
    late_overlay: Vec<Sample>,
    last_sealed_max_ts: Option<i64>,
    pub total_accepted: u64,
}

impl SeriesBuffer {
    pub fn new(series_id: u64, series_key: String, metric: String, capacity: usize) -> Self {
        Self {
            series_id,
            series_key,
            metric,
            hot_head: Vec::with_capacity(capacity.min(256)),
            late_overlay: Vec::new(),
            last_sealed_max_ts: None,
            total_accepted: 0,
        }
    }

    pub fn hot_len(&self) -> usize {
        self.hot_head.len()
    }

    pub fn overlay_len(&self) -> usize {
        self.late_overlay.len()
    }

    /// Appends a sample, returning a sealed `GorillaChunk` once `chunk_capacity` is reached.
    pub fn push(
        &mut self,
        sample: Sample,
        chunk_capacity: usize,
        ooo_buffer_cap: usize,
    ) -> Result<Option<GorillaChunk>, String> {
        self.total_accepted += 1;

        if let Some(sealed_max) = self.last_sealed_max_ts {
            if sample.ts_ms < sealed_max {
                self.late_overlay.push(sample);
                self.late_overlay.sort_by_key(|s| s.ts_ms);
                // Bound overlay memory cleanly by evicting oldest? Never silently drop:
                // keep bounded cap checked by caller via flush or reasonable limit.
                if self.late_overlay.len() > ooo_buffer_cap.max(16) * 4 {
                    self.late_overlay.sort_by_key(|s| s.ts_ms);
                    // Re-pack oldest overlay slice into a sealed Gorilla patch chunk.
                    let half = self.late_overlay.len() / 2;
                    let patch: Vec<Sample> = self.late_overlay.drain(..half).collect();
                    let chunk = encode_chunk(&patch, None)?;
                    return Ok(Some(chunk));
                }
                return Ok(None);
            }
        }

        self.hot_head.push(sample);
        if self.hot_head.len() >= chunk_capacity {
            return self.seal().map(Some);
        }
        Ok(None)
    }

    /// Forces sealing of any buffered hot-head samples into an immutable Gorilla chunk.
    pub fn seal(&mut self) -> Result<GorillaChunk, String> {
        if self.hot_head.is_empty() {
            return Err("hot head is empty".to_string());
        }
        let unsorted_bytes = encode_size_only(&self.hot_head);
        let mut sorted = std::mem::take(&mut self.hot_head);
        sorted.sort_by_key(|s| s.ts_ms);
        let chunk = encode_chunk(&sorted, Some(unsorted_bytes))?;
        self.last_sealed_max_ts = Some(
            self.last_sealed_max_ts
                .map_or(chunk.zone.max_ts, |prev| prev.max(chunk.zone.max_ts)),
        );
        Ok(chunk)
    }

    /// Collects hot-head and overlay samples overlapping `[start_ms, end_ms]`.
    pub fn collect_in_memory(&self, start_ms: i64, end_ms: i64, out: &mut Vec<Sample>) {
        for &s in &self.hot_head {
            if s.ts_ms >= start_ms && s.ts_ms <= end_ms {
                out.push(s);
            }
        }
        for &s in &self.late_overlay {
            if s.ts_ms >= start_ms && s.ts_ms <= end_ms {
                out.push(s);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gorilla::codec::decode_chunk;

    #[test]
    fn reordering_improves_or_matches_unsorted_gorilla_size() {
        let mut buf = SeriesBuffer::new(1, "cpu".into(), "cpu".into(), 64);
        let base = 1_767_139_200_000i64;
        // Inject strongly interleaved timestamps simulating network reordering.
        let mut sealed = None;
        for i in 0..32i64 {
            let jitter = if i % 2 == 0 { 15_000 } else { -12_000 };
            let ts = base + i * 1_000 + jitter;
            sealed = buf
                .push(
                    Sample {
                        ts_ms: ts,
                        value: 50.0,
                    },
                    32,
                    64,
                )
                .unwrap();
        }
        let chunk = sealed.expect("should seal at capacity 32");
        assert!(
            chunk.compressed_bytes() <= chunk.unsorted_gorilla_bytes,
            "sorted {} should beat unsorted {}",
            chunk.compressed_bytes(),
            chunk.unsorted_gorilla_bytes
        );
        let decoded = decode_chunk(&chunk).unwrap();
        for pair in decoded.windows(2) {
            assert!(pair[0].ts_ms <= pair[1].ts_ms);
        }
    }
}

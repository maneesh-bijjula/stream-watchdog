//! Immutable time-partitioned TSDB chunk segments (NOT an LSM tree).
//!
//! Each sealed segment directory `seg-<id>/` holds:
//! - `chunks.bin`: concatenated Gorilla compressed blocks (`[len u32 | crc u32 | bit_len u32 | sample_cnt u32 | payload]`)
//! - `series.dict`: `series_id_hex\tseries_key\tmetric`
//! - `index.bin`: JSON index with chunk zone maps + inverted label posting lists
//! - `manifest.json` (+ `manifest.json.bak` fallback): atomic temp + sync + rename

use crate::core::crc32c;
use crate::core::json::{parse as parse_json, push_escaped_str, push_f64, JsonValue};
use crate::gorilla::codec::{decode_raw, Sample};
use crate::gorilla::series_buffer::SealedChunkRecord;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct SegmentManifest {
    pub segment_id: u64,
    pub chunk_count: usize,
    pub min_ts: i64,
    pub max_ts: i64,
    pub chunks_crc32c: u32,
    pub index_crc32c: u32,
    pub dict_crc32c: u32,
}

#[derive(Debug, Clone)]
pub struct SegmentIndexEntry {
    pub chunk_id: u64,
    pub series_id: u64,
    pub series_key: String,
    pub offset: u64,
    pub byte_len: u32,
    pub bit_len: u32,
    pub sample_count: u32,
    pub crc32c: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_val: f64,
    pub max_val: f64,
    pub sum: f64,
}

#[derive(Debug, Clone)]
pub struct SegmentQueryResult {
    pub samples: Vec<Sample>,
    pub chunks_scanned: usize,
    pub chunks_pruned: usize,
    pub corrupt_chunks_isolated: usize,
    pub used_backup_manifest: bool,
}

/// Writes an immutable segment directory atomically (temp files -> sync -> rename).
pub fn write_segment(
    root_dir: impl AsRef<Path>,
    segment_id: u64,
    records: &[SealedChunkRecord],
) -> Result<(PathBuf, SegmentManifest), String> {
    if records.is_empty() {
        return Err("cannot write empty segment".to_string());
    }
    let seg_dir = root_dir.as_ref().join(format!("seg-{segment_id:06}"));
    fs::create_dir_all(&seg_dir)
        .map_err(|e| format!("create segment dir {}: {e}", seg_dir.display()))?;

    let mut chunks_bytes = Vec::new();
    let mut dict_lines: BTreeMap<u64, (String, String)> = BTreeMap::new();
    let mut postings: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut entries = Vec::with_capacity(records.len());

    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;

    for rec in records {
        let offset = chunks_bytes.len() as u64;
        let payload = &rec.chunk.payload;
        chunks_bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        chunks_bytes.extend_from_slice(&rec.chunk.crc32c.to_le_bytes());
        chunks_bytes.extend_from_slice(&(rec.chunk.bit_len as u32).to_le_bytes());
        chunks_bytes.extend_from_slice(&rec.chunk.sample_count.to_le_bytes());
        chunks_bytes.extend_from_slice(payload);

        let byte_len = (16 + payload.len()) as u32;
        dict_lines
            .entry(rec.series_id)
            .or_insert_with(|| (rec.series_key.clone(), rec.metric.clone()));
        for tag in extract_label_tags(&rec.series_key) {
            postings
                .entry(tag)
                .or_default()
                .insert(format!("{:016x}", rec.series_id));
        }
        min_ts = min_ts.min(rec.chunk.zone.min_ts);
        max_ts = max_ts.max(rec.chunk.zone.max_ts);

        entries.push(SegmentIndexEntry {
            chunk_id: rec.chunk_id,
            series_id: rec.series_id,
            series_key: rec.series_key.clone(),
            offset,
            byte_len,
            bit_len: rec.chunk.bit_len as u32,
            sample_count: rec.chunk.sample_count,
            crc32c: rec.chunk.crc32c,
            min_ts: rec.chunk.zone.min_ts,
            max_ts: rec.chunk.zone.max_ts,
            min_val: rec.chunk.zone.min_val,
            max_val: rec.chunk.zone.max_val,
            sum: rec.chunk.zone.sum,
        });
    }

    let mut dict_buf = String::new();
    for (sid, (key, metric)) in &dict_lines {
        let _ = writeln!(dict_buf, "{sid:016x}\t{key}\t{metric}");
    }

    let index_json = serialize_index(&entries, &postings);
    let chunks_crc = crc32c::checksum(&chunks_bytes);
    let dict_crc = crc32c::checksum(dict_buf.as_bytes());
    let index_crc = crc32c::checksum(index_json.as_bytes());

    atomic_write(&seg_dir.join("chunks.bin"), &chunks_bytes)?;
    atomic_write(&seg_dir.join("series.dict"), dict_buf.as_bytes())?;
    atomic_write(&seg_dir.join("index.bin"), index_json.as_bytes())?;

    let manifest = SegmentManifest {
        segment_id,
        chunk_count: records.len(),
        min_ts,
        max_ts,
        chunks_crc32c: chunks_crc,
        index_crc32c: index_crc,
        dict_crc32c: dict_crc,
    };
    let manifest_json = format!(
        "{{\"segment_id\":{},\"chunk_count\":{},\"min_ts\":{},\"max_ts\":{},\"chunks_crc32c\":\"{:08x}\",\"index_crc32c\":\"{:08x}\",\"dict_crc32c\":\"{:08x}\"}}",
        manifest.segment_id,
        manifest.chunk_count,
        manifest.min_ts,
        manifest.max_ts,
        manifest.chunks_crc32c,
        manifest.index_crc32c,
        manifest.dict_crc32c
    );
    // Write backup first so a torn primary manifest falls back cleanly.
    atomic_write(&seg_dir.join("manifest.json.bak"), manifest_json.as_bytes())?;
    atomic_write(&seg_dir.join("manifest.json"), manifest_json.as_bytes())?;
    Ok((seg_dir, manifest))
}

/// Loads manifest with automatic fallback to `manifest.json.bak` if primary is torn.
pub fn read_manifest(seg_dir: impl AsRef<Path>) -> Result<(SegmentManifest, bool), String> {
    let dir = seg_dir.as_ref();
    let primary = dir.join("manifest.json");
    if let Ok(m) = try_parse_manifest(&primary) {
        return Ok((m, false));
    }
    let backup = dir.join("manifest.json.bak");
    if let Ok(m) = try_parse_manifest(&backup) {
        return Ok((m, true));
    }
    Err(format!(
        "both primary and backup manifests corrupt or missing in {}",
        dir.display()
    ))
}

/// Queries a sealed segment by `series_id` and `[start_ms, end_ms]` with zone-map
/// pruning and per-chunk CRC fault isolation (corrupt chunks never kill siblings).
pub fn query_segment(
    seg_dir: impl AsRef<Path>,
    series_id: u64,
    start_ms: i64,
    end_ms: i64,
) -> Result<SegmentQueryResult, String> {
    let dir = seg_dir.as_ref();
    let (manifest, used_backup_manifest) = read_manifest(dir)?;
    let index_raw =
        fs::read(dir.join("index.bin")).map_err(|e| format!("read segment index.bin: {e}"))?;
    if crc32c::checksum(&index_raw) != manifest.index_crc32c {
        return Err("segment index.bin CRC32C mismatch".to_string());
    }
    let index_text = std::str::from_utf8(&index_raw).map_err(|_| "invalid UTF-8 in index.bin")?;
    let entries = parse_index_entries(index_text)?;

    let mut chunks_file =
        File::open(dir.join("chunks.bin")).map_err(|e| format!("open segment chunks.bin: {e}"))?;

    let mut samples = Vec::new();
    let mut chunks_scanned = 0usize;
    let mut chunks_pruned = 0usize;
    let mut corrupt_chunks_isolated = 0usize;

    for e in entries {
        if e.series_id != series_id {
            continue;
        }
        if e.max_ts < start_ms || e.min_ts > end_ms {
            chunks_pruned += 1;
            continue;
        }
        chunks_scanned += 1;
        if chunks_file.seek(SeekFrom::Start(e.offset)).is_err() {
            corrupt_chunks_isolated += 1;
            continue;
        }
        let mut block = vec![0u8; e.byte_len as usize];
        if block.len() < 16 || chunks_file.read_exact(&mut block).is_err() {
            corrupt_chunks_isolated += 1;
            continue;
        }
        let payload_len = u32::from_le_bytes([block[0], block[1], block[2], block[3]]) as usize;
        let stored_crc = u32::from_le_bytes([block[4], block[5], block[6], block[7]]);
        let bit_len = u32::from_le_bytes([block[8], block[9], block[10], block[11]]) as usize;
        let sample_cnt = u32::from_le_bytes([block[12], block[13], block[14], block[15]]) as usize;
        if 16 + payload_len != block.len() {
            corrupt_chunks_isolated += 1;
            continue;
        }
        let payload = &block[16..];
        if crc32c::checksum(payload) != stored_crc || stored_crc != e.crc32c {
            // Quarantine corrupted Gorilla block without crashing or losing sibling chunks.
            corrupt_chunks_isolated += 1;
            continue;
        }
        match decode_raw(payload, bit_len, sample_cnt) {
            Ok(decoded) => {
                for s in decoded {
                    if s.ts_ms >= start_ms && s.ts_ms <= end_ms {
                        samples.push(s);
                    }
                }
            }
            Err(_) => {
                corrupt_chunks_isolated += 1;
            }
        }
    }

    samples.sort_by_key(|s| s.ts_ms);
    Ok(SegmentQueryResult {
        samples,
        chunks_scanned,
        chunks_pruned,
        corrupt_chunks_isolated,
        used_backup_manifest,
    })
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    {
        let mut f =
            File::create(&tmp).map_err(|e| format!("create temp file {}: {e}", tmp.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("write temp file {}: {e}", tmp.display()))?;
        f.sync_all()
            .map_err(|e| format!("sync temp file {}: {e}", tmp.display()))?;
    }
    fs::rename(&tmp, path)
        .map_err(|e| format!("atomic rename {} -> {}: {e}", tmp.display(), path.display()))?;
    Ok(())
}

fn try_parse_manifest(path: &Path) -> Result<SegmentManifest, String> {
    let text = fs::read_to_string(path).map_err(|e| e.to_string())?;
    let val = parse_json(&text)?;
    let obj = val.as_object().ok_or("manifest must be JSON object")?;
    let parse_hex = |key: &str| -> Result<u32, String> {
        let s = obj
            .get(key)
            .and_then(JsonValue::as_str)
            .ok_or_else(|| format!("missing {key}"))?;
        u32::from_str_radix(s, 16).map_err(|e| e.to_string())
    };
    Ok(SegmentManifest {
        segment_id: obj
            .get("segment_id")
            .and_then(JsonValue::as_i64)
            .ok_or("missing segment_id")? as u64,
        chunk_count: obj
            .get("chunk_count")
            .and_then(JsonValue::as_i64)
            .ok_or("missing chunk_count")? as usize,
        min_ts: obj
            .get("min_ts")
            .and_then(JsonValue::as_i64)
            .ok_or("missing min_ts")?,
        max_ts: obj
            .get("max_ts")
            .and_then(JsonValue::as_i64)
            .ok_or("missing max_ts")?,
        chunks_crc32c: parse_hex("chunks_crc32c")?,
        index_crc32c: parse_hex("index_crc32c")?,
        dict_crc32c: parse_hex("dict_crc32c")?,
    })
}

fn serialize_index(
    entries: &[SegmentIndexEntry],
    postings: &BTreeMap<String, BTreeSet<String>>,
) -> String {
    let mut out = String::from("{\"chunks\":[");
    for (i, e) in entries.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"chunk_id\":{},\"series_id\":\"{:016x}\",\"series_key\":",
            e.chunk_id, e.series_id
        );
        push_escaped_str(&mut out, &e.series_key);
        let _ = write!(
            out,
            ",\"offset\":{},\"byte_len\":{},\"bit_len\":{},\"sample_count\":{},\"crc32c\":\"{:08x}\",\"min_ts\":{},\"max_ts\":{},\"min_val\":",
            e.offset, e.byte_len, e.bit_len, e.sample_count, e.crc32c, e.min_ts, e.max_ts
        );
        push_f64(&mut out, e.min_val);
        out.push_str(",\"max_val\":");
        push_f64(&mut out, e.max_val);
        out.push_str(",\"sum\":");
        push_f64(&mut out, e.sum);
        out.push('}');
    }
    out.push_str("],\"label_postings\":{");
    for (i, (tag, ids)) in postings.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        push_escaped_str(&mut out, tag);
        out.push_str(":[");
        for (j, id) in ids.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            push_escaped_str(&mut out, id);
        }
        out.push(']');
    }
    out.push_str("}}");
    out
}

fn parse_index_entries(text: &str) -> Result<Vec<SegmentIndexEntry>, String> {
    let val = parse_json(text)?;
    let arr = val
        .as_object()
        .and_then(|o| o.get("chunks"))
        .and_then(JsonValue::as_array)
        .ok_or("index.bin missing chunks array")?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let o = item.as_object().ok_or("chunk entry must be object")?;
        let sid_str = o
            .get("series_id")
            .and_then(JsonValue::as_str)
            .ok_or("missing series_id")?;
        let crc_str = o
            .get("crc32c")
            .and_then(JsonValue::as_str)
            .ok_or("missing crc32c")?;
        out.push(SegmentIndexEntry {
            chunk_id: o
                .get("chunk_id")
                .and_then(JsonValue::as_i64)
                .ok_or("missing chunk_id")? as u64,
            series_id: u64::from_str_radix(sid_str, 16).map_err(|e| e.to_string())?,
            series_key: o
                .get("series_key")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_string(),
            offset: o
                .get("offset")
                .and_then(JsonValue::as_i64)
                .ok_or("missing offset")? as u64,
            byte_len: o
                .get("byte_len")
                .and_then(JsonValue::as_i64)
                .ok_or("missing byte_len")? as u32,
            bit_len: o
                .get("bit_len")
                .and_then(JsonValue::as_i64)
                .ok_or("missing bit_len")? as u32,
            sample_count: o
                .get("sample_count")
                .and_then(JsonValue::as_i64)
                .ok_or("missing sample_count")? as u32,
            crc32c: u32::from_str_radix(crc_str, 16).map_err(|e| e.to_string())?,
            min_ts: o
                .get("min_ts")
                .and_then(JsonValue::as_i64)
                .ok_or("missing min_ts")?,
            max_ts: o
                .get("max_ts")
                .and_then(JsonValue::as_i64)
                .ok_or("missing max_ts")?,
            min_val: o.get("min_val").and_then(JsonValue::as_f64).unwrap_or(0.0),
            max_val: o.get("max_val").and_then(JsonValue::as_f64).unwrap_or(0.0),
            sum: o.get("sum").and_then(JsonValue::as_f64).unwrap_or(0.0),
        });
    }
    Ok(out)
}

fn extract_label_tags(series_key: &str) -> Vec<String> {
    let Some(start) = series_key.find('{') else {
        return Vec::new();
    };
    let Some(end) = series_key.rfind('}') else {
        return Vec::new();
    };
    if end <= start + 1 {
        return Vec::new();
    }
    series_key[start + 1..end]
        .split(',')
        .map(|kv| kv.replace('"', ""))
        .collect()
}

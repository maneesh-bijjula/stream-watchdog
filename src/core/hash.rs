//! Deterministic hashing and canonical series-key construction.

use std::collections::BTreeMap;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Max lengths enforced at ingestion boundary to prevent unbounded allocations.
pub const MAX_METRIC_NAME_BYTES: usize = 128;
pub const MAX_LABEL_PAIRS: usize = 32;
pub const MAX_LABEL_KEY_BYTES: usize = 64;
pub const MAX_LABEL_VALUE_BYTES: usize = 128;

/// Finalizes a 64-bit hash with SplitMix64 mixing for strong avalanche properties.
#[inline]
pub fn mix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Computes a deterministic 64-bit FNV-1a hash followed by SplitMix64 finalization.
#[inline]
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = FNV_OFFSET_BASIS;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    mix64(h)
}

/// Canonicalized telemetry series identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalSeries {
    pub id: u64,
    pub key: String,
    pub metric: String,
    pub labels: BTreeMap<String, String>,
}

/// Validates metric/label constraints and builds a canonical sorted series key.
pub fn canonicalize_series(
    metric: &str,
    labels: &BTreeMap<String, String>,
) -> Result<CanonicalSeries, String> {
    let metric = metric.trim();
    if metric.is_empty() {
        return Err("metric name must not be empty".to_string());
    }
    if metric.len() > MAX_METRIC_NAME_BYTES {
        return Err(format!(
            "metric name exceeds max length {MAX_METRIC_NAME_BYTES}"
        ));
    }
    if !metric
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
    {
        return Err(format!("metric name contains invalid characters: {metric}"));
    }
    if labels.len() > MAX_LABEL_PAIRS {
        return Err(format!("label count exceeds max {MAX_LABEL_PAIRS}"));
    }

    let mut key = String::with_capacity(metric.len() + labels.len() * 24 + 2);
    key.push_str(metric);
    if !labels.is_empty() {
        key.push('{');
        for (idx, (k, v)) in labels.iter().enumerate() {
            if k.is_empty() || k.len() > MAX_LABEL_KEY_BYTES {
                return Err(format!("invalid label key length for '{k}'"));
            }
            if !k
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
            {
                return Err(format!("invalid label key characters: '{k}'"));
            }
            if v.len() > MAX_LABEL_VALUE_BYTES {
                return Err(format!(
                    "label value for '{k}' exceeds max length {MAX_LABEL_VALUE_BYTES}"
                ));
            }
            if v.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return Err(format!("label value for '{k}' contains control characters"));
            }
            if idx > 0 {
                key.push(',');
            }
            key.push_str(k);
            key.push_str("=\"");
            for ch in v.chars() {
                match ch {
                    '\\' => key.push_str("\\\\"),
                    '"' => key.push_str("\\\""),
                    _ => key.push(ch),
                }
            }
            key.push('"');
        }
        key.push('}');
    }

    Ok(CanonicalSeries {
        id: hash_bytes(key.as_bytes()),
        key,
        metric: metric.to_string(),
        labels: labels.clone(),
    })
}

/// Computes a fast composite hash for `(series_id, ts_ms)` deduplication.
#[inline]
pub fn hash_series_ts(series_id: u64, ts_ms: i64) -> u64 {
    mix64(series_id ^ mix64(ts_ms as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_key_is_label_order_independent() {
        let mut a = BTreeMap::new();
        a.insert("region".to_string(), "us-west".to_string());
        a.insert("env".to_string(), "prod".to_string());

        let mut b = BTreeMap::new();
        b.insert("env".to_string(), "prod".to_string());
        b.insert("region".to_string(), "us-west".to_string());

        let ca = canonicalize_series("http.server.latency", &a).unwrap();
        let cb = canonicalize_series("http.server.latency", &b).unwrap();
        assert_eq!(ca.id, cb.id);
        assert_eq!(
            ca.key,
            r#"http.server.latency{env="prod",region="us-west"}"#
        );
    }

    #[test]
    fn rejects_invalid_metric_and_oversized_labels() {
        let empty = BTreeMap::new();
        assert!(canonicalize_series("", &empty).is_err());
        assert!(canonicalize_series("bad metric!", &empty).is_err());
        let mut too_many = BTreeMap::new();
        for i in 0..=MAX_LABEL_PAIRS {
            too_many.insert(format!("k{i}"), "v".to_string());
        }
        assert!(canonicalize_series("cpu.usage", &too_many).is_err());
    }
}

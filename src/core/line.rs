//! Clean-room text line protocol parser (`metric,k=v,... value [ts_ms]`).

use std::collections::BTreeMap;

/// A single parsed raw telemetry sample prior to canonicalization/validation.
#[derive(Debug, Clone, PartialEq)]
pub struct RawPoint {
    pub metric: String,
    pub labels: BTreeMap<String, String>,
    pub value: f64,
    pub ts_ms: Option<i64>,
    pub partition: Option<String>,
}

/// Parses one line of text wire protocol.
///
/// Format: `metric[,label=value,...] <float_value> [ts_ms]`
/// Optional escaping with `\` for commas, equals, spaces, and backslashes in label values.
pub fn parse_line(line: &str) -> Result<RawPoint, String> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err("empty line".to_string());
    }

    // Split measurement+tags from value+ts on the first unescaped space/tab.
    let (head, rest) =
        split_unescaped_ws(trimmed).ok_or_else(|| "line missing value field".to_string())?;
    let mut parts = rest.split_ascii_whitespace();
    let value_str = parts
        .next()
        .ok_or_else(|| "line missing value field".to_string())?;
    let value = value_str
        .parse::<f64>()
        .map_err(|_| format!("invalid float value: '{value_str}'"))?;
    if !value.is_finite() {
        return Err(format!("non-finite float value rejected: '{value_str}'"));
    }

    let ts_ms = match parts.next() {
        Some(ts_str) => {
            let ts = ts_str
                .parse::<i64>()
                .map_err(|_| format!("invalid timestamp ms: '{ts_str}'"))?;
            Some(ts)
        }
        None => None,
    };
    if parts.next().is_some() {
        return Err("unexpected extra field in line protocol".to_string());
    }

    let segments = split_unescaped(head, b',');
    let metric = unescape(segments[0]);
    if metric.is_empty() {
        return Err("metric name must not be empty".to_string());
    }

    let mut labels = BTreeMap::new();
    let mut partition = None;
    for seg in &segments[1..] {
        if seg.is_empty() {
            return Err("empty label segment in line protocol".to_string());
        }
        let eq_pos =
            find_unescaped(seg, b'=').ok_or_else(|| format!("label missing '=': '{seg}'"))?;
        let key = unescape(&seg[..eq_pos]);
        let val = unescape(&seg[eq_pos + 1..]);
        if key == "partition" {
            partition = Some(val.clone());
        }
        labels.insert(key, val);
    }

    Ok(RawPoint {
        metric,
        labels,
        value,
        ts_ms,
        partition,
    })
}

fn split_unescaped_ws(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            escaped = true;
            continue;
        }
        if b == b' ' || b == b'\t' {
            return Some((&s[..i], s[i + 1..].trim_start()));
        }
    }
    None
}

fn split_unescaped(s: &str, delim: u8) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            escaped = true;
            continue;
        }
        if b == delim {
            out.push(&s[start..i]);
            start = i + 1;
        }
    }
    out.push(&s[start..]);
    out
}

fn find_unescaped(s: &str, delim: u8) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            escaped = true;
            continue;
        }
        if b == delim {
            return Some(i);
        }
    }
    None
}

fn unescape(s: &str) -> String {
    if !s.contains('\\') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_escaped_labels_and_timestamp() {
        let p = parse_line(r"http.latency,region=us-west,route=/api/v1\,items,partition=edge-1 18.75 1767139200123")
            .unwrap();
        assert_eq!(p.metric, "http.latency");
        assert_eq!(
            p.labels.get("route").map(String::as_str),
            Some("/api/v1,items")
        );
        assert_eq!(p.partition.as_deref(), Some("edge-1"));
        assert_eq!(p.value, 18.75);
        assert_eq!(p.ts_ms, Some(1_767_139_200_123));
    }

    #[test]
    fn rejects_nan_and_extra_fields() {
        assert!(parse_line("cpu.usage NaN 1000").is_err());
        assert!(parse_line("cpu.usage inf 1000").is_err());
        assert!(parse_line("cpu.usage 1.0 1000 extra").is_err());
    }
}

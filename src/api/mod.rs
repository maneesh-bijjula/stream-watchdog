//! HTTP route dispatch and deterministic JSON serialization (zero deps).

use crate::core::json::{parse as parse_json, push_escaped_str, push_f64, JsonValue};
use crate::core::line::{parse_line, RawPoint};
use crate::engine::{now_ms, BatchResult, WatchdogEngine};
use crate::ingest::http::{HttpRequest, HttpResponse};
use std::collections::BTreeMap;
use std::fmt::Write as _;

pub fn route(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let path = req.path.as_str();
    match (req.method.as_str(), path) {
        ("GET", "/") => {
            let s = engine.stats();
            let mut out = String::from("{");
            let _ = write!(
                out,
                "\"service\":\"stream-watchdog\",\"version\":\"{}\",\"status\":\"ok\",\"active_series\":{},\"sealed_chunks\":{},\"drift\":{},\"endpoints\":[\"/healthz\",\"/readyz\",\"/v1/ingest/points\",\"/v1/ingest/line\",\"/v1/query/range\",\"/v1/series\",\"/v1/chunks\",\"/v1/chunks/{{id}}/xray\",\"/v1/watermarks\",\"/v1/windows\",\"/v1/late-events\",\"/v1/accounting\",\"/v1/stats\",\"/metrics\"]",
                s.version, s.active_series, s.compression.sealed_chunks, s.accounting.drift
            );
            out.push('}');
            HttpResponse::json(200, "OK", out)
        }
        ("GET", "/healthz") => HttpResponse::json(
            200,
            "OK",
            format!(
                "{{\"status\":\"ok\",\"version\":\"{}\"}}",
                env!("CARGO_PKG_VERSION")
            ),
        ),
        ("GET", "/readyz") => {
            if engine.is_ready() {
                HttpResponse::json(200, "OK", "{\"status\":\"ready\"}".to_string())
            } else {
                HttpResponse::error(503, "Service Unavailable", "engine not ready")
            }
        }
        ("POST", "/v1/ingest/points") => handle_ingest_json(req, engine),
        ("POST", "/v1/ingest/line") => handle_ingest_line(req, engine),
        ("GET", "/v1/query/range") => handle_query_range(req, engine),
        ("GET", "/v1/series") => handle_list_series(req, engine),
        ("GET", "/v1/chunks") => handle_list_chunks(req, engine),
        ("GET", "/v1/watermarks") => handle_watermarks(engine),
        ("GET", "/v1/windows") => handle_windows(req, engine),
        ("GET", "/v1/late-events") => handle_late_events(req, engine),
        ("GET", "/v1/accounting") => handle_accounting(engine),
        ("GET", "/v1/stats") => handle_stats(engine),
        ("GET", "/metrics") => HttpResponse::text(
            200,
            "OK",
            "text/plain; version=0.0.4; charset=utf-8",
            engine.render_prometheus_metrics(),
        ),
        ("GET", p) if p.starts_with("/v1/chunks/") && p.ends_with("/xray") => {
            let middle = &p["/v1/chunks/".len()..p.len() - "/xray".len()];
            match middle.parse::<u64>() {
                Ok(id) => handle_chunk_xray(id, engine),
                Err(_) => HttpResponse::error(400, "Bad Request", "invalid chunk id"),
            }
        }
        _ => HttpResponse::error(404, "Not Found", "route not found"),
    }
}

fn handle_ingest_json(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => {
            engine.record_invalid_input();
            return HttpResponse::error(400, "Bad Request", "request body must be valid UTF-8");
        }
    };
    let parsed = match parse_json(text) {
        Ok(v) => v,
        Err(e) => {
            engine.record_invalid_input();
            return HttpResponse::error(400, "Bad Request", &format!("invalid JSON: {e}"));
        }
    };

    let raw_items: &[JsonValue] = if let Some(obj) = parsed.as_object() {
        match obj.get("points").and_then(JsonValue::as_array) {
            Some(arr) => arr,
            None => {
                // Allow single point object directly as well.
                return ingest_json_items(std::slice::from_ref(&parsed), engine);
            }
        }
    } else if let Some(arr) = parsed.as_array() {
        arr
    } else {
        engine.record_invalid_input();
        return HttpResponse::error(
            400,
            "Bad Request",
            "expected JSON object or array of points",
        );
    };

    ingest_json_items(raw_items, engine)
}

fn ingest_json_items(items: &[JsonValue], engine: &WatchdogEngine) -> HttpResponse {
    let mut points = Vec::with_capacity(items.len());
    let mut parse_errors = Vec::new();
    let mut invalid_parse = 0u64;

    for item in items {
        let Some(obj) = item.as_object() else {
            invalid_parse += 1;
            engine.record_invalid_input();
            if parse_errors.len() < 16 {
                parse_errors.push("each point must be a JSON object".to_string());
            }
            continue;
        };
        let metric = match obj.get("metric").and_then(JsonValue::as_str) {
            Some(m) => m.to_string(),
            None => {
                invalid_parse += 1;
                engine.record_invalid_input();
                if parse_errors.len() < 16 {
                    parse_errors.push("point missing string field 'metric'".to_string());
                }
                continue;
            }
        };
        let value = match obj.get("value").and_then(JsonValue::as_f64) {
            Some(v) => v,
            None => {
                invalid_parse += 1;
                engine.record_invalid_input();
                if parse_errors.len() < 16 {
                    parse_errors.push("point missing numeric field 'value'".to_string());
                }
                continue;
            }
        };
        let ts_ms = match obj.get("ts_ms") {
            None | Some(JsonValue::Null) => None,
            Some(v) => match v.as_i64() {
                Some(ts) => Some(ts),
                None => {
                    invalid_parse += 1;
                    engine.record_invalid_input();
                    if parse_errors.len() < 16 {
                        parse_errors.push("field 'ts_ms' must be an integer".to_string());
                    }
                    continue;
                }
            },
        };
        let partition = obj
            .get("partition")
            .and_then(JsonValue::as_str)
            .map(ToString::to_string);

        let mut labels = BTreeMap::new();
        if let Some(lval) = obj.get("labels") {
            match lval.as_object() {
                Some(map) => {
                    for (k, v) in map {
                        if let Some(s) = v.as_str() {
                            labels.insert(k.clone(), s.to_string());
                        }
                    }
                }
                None => {
                    invalid_parse += 1;
                    engine.record_invalid_input();
                    if parse_errors.len() < 16 {
                        parse_errors
                            .push("field 'labels' must be an object of strings".to_string());
                    }
                    continue;
                }
            }
        }
        points.push(RawPoint {
            metric,
            labels,
            value,
            ts_ms,
            partition,
        });
    }

    let mut res = engine.ingest_batch(points, now_ms());
    res.invalid += invalid_parse;
    for e in parse_errors {
        if res.errors.len() < 16 {
            res.errors.push(e);
        }
    }
    let status = if res.invalid > 0 && res.accepted == 0 && res.side_output == 0 && res.deduped == 0
    {
        (400, "Bad Request")
    } else {
        (202, "Accepted")
    };
    HttpResponse::json(status.0, status.1, format_batch_result(&res))
}

fn handle_ingest_line(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => {
            engine.record_invalid_input();
            return HttpResponse::error(400, "Bad Request", "request body must be valid UTF-8");
        }
    };
    let mut points = Vec::new();
    let mut parse_errors = Vec::new();
    let mut invalid_parse = 0u64;

    for (line_no, raw_line) in text.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        match parse_line(trimmed) {
            Ok(p) => points.push(p),
            Err(e) => {
                invalid_parse += 1;
                engine.record_invalid_input();
                if parse_errors.len() < 16 {
                    parse_errors.push(format!("line {}: {e}", line_no + 1));
                }
            }
        }
    }

    let mut res = engine.ingest_batch(points, now_ms());
    res.invalid += invalid_parse;
    for e in parse_errors {
        if res.errors.len() < 16 {
            res.errors.push(e);
        }
    }
    let status = if res.invalid > 0 && res.accepted == 0 && res.side_output == 0 && res.deduped == 0
    {
        (400, "Bad Request")
    } else {
        (202, "Accepted")
    };
    HttpResponse::json(status.0, status.1, format_batch_result(&res))
}

fn handle_query_range(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let Some(series) = req.query.get("series") else {
        return HttpResponse::error(400, "Bad Request", "missing required query param 'series'");
    };
    let now = now_ms();
    let start_ms = match req.query.get("start_ms") {
        Some(v) => match v.parse::<i64>() {
            Ok(n) => n,
            Err(_) => return HttpResponse::error(400, "Bad Request", "invalid start_ms"),
        },
        None => now.saturating_sub(3_600_000),
    };
    let end_ms = match req.query.get("end_ms") {
        Some(v) => match v.parse::<i64>() {
            Ok(n) => n,
            Err(_) => return HttpResponse::error(400, "Bad Request", "invalid end_ms"),
        },
        None => now,
    };
    let step_ms = match req.query.get("step_ms") {
        Some(v) => match v.parse::<i64>() {
            Ok(n) if n > 0 => Some(n),
            _ => return HttpResponse::error(400, "Bad Request", "invalid step_ms"),
        },
        None => None,
    };
    let agg = req.query.get("agg").map(String::as_str).unwrap_or("avg");

    match engine.query_range(series, start_ms, end_ms, step_ms, agg) {
        Ok(res) => {
            let mut out = String::from("{\"series\":");
            push_escaped_str(&mut out, &res.series_key);
            let _ = write!(
                out,
                ",\"chunks_scanned\":{},\"chunks_pruned\":{},\"raw_points_decoded\":{},\"points\":[",
                res.chunks_scanned, res.chunks_pruned, res.raw_points_decoded
            );
            for (i, pt) in res.points.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(out, "[{},", pt.ts_ms);
                push_f64(&mut out, pt.value);
                out.push(']');
            }
            out.push_str("]}");
            HttpResponse::json(200, "OK", out)
        }
        Err(e) => HttpResponse::error(400, "Bad Request", &e),
    }
}

fn handle_list_series(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let limit = parse_limit(req, 100, 1_000);
    let items = engine.list_series(limit);
    let mut out = String::from("{\"series\":[");
    for (i, s) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"series_id\":\"{:016x}\",\"series_key\":",
            s.series_id
        );
        push_escaped_str(&mut out, &s.series_key);
        out.push_str(",\"metric\":");
        push_escaped_str(&mut out, &s.metric);
        let _ = write!(
            out,
            ",\"hot_samples\":{},\"overlay_samples\":{},\"total_accepted\":{}}}",
            s.hot_samples, s.overlay_samples, s.total_accepted
        );
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_list_chunks(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let limit = parse_limit(req, 50, 500);
    let items = engine.list_chunks(limit);
    let mut out = String::from("{\"chunks\":[");
    for (i, r) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let c = &r.chunk;
        let _ = write!(out, "{{\"chunk_id\":{},\"series_key\":", r.chunk_id);
        push_escaped_str(&mut out, &r.series_key);
        let _ = write!(
            out,
            ",\"sample_count\":{},\"min_ts\":{},\"max_ts\":{},\"compressed_bytes\":{},\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"crc32c\":\"{:08x}\"}}",
            c.sample_count,
            c.zone.min_ts,
            c.zone.max_ts,
            c.compressed_bytes(),
            c.raw_bytes,
            c.delta_only_bytes,
            c.unsorted_gorilla_bytes,
            c.bytes_per_sample(),
            c.ratio_vs_raw(),
            c.crc32c
        );
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_chunk_xray(chunk_id: u64, engine: &WatchdogEngine) -> HttpResponse {
    match engine.chunk_xray(chunk_id) {
        Ok(None) => HttpResponse::error(404, "Not Found", "chunk not found"),
        Err(e) => HttpResponse::error(500, "Internal Server Error", &e),
        Ok(Some((rec, xray))) => {
            let c = &rec.chunk;
            let mut out = String::from("{");
            let _ = write!(out, "\"chunk_id\":{},\"series_key\":", rec.chunk_id);
            push_escaped_str(&mut out, &rec.series_key);
            let _ = write!(
                out,
                ",\"sample_count\":{},\"bit_len\":{},\"compressed_bytes\":{},\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"crc32c\":\"{:08x}\",\"round_trip_exact\":{},\"max_ulp_diff\":{},\"histogram\":",
                c.sample_count,
                c.bit_len,
                c.compressed_bytes(),
                c.raw_bytes,
                c.delta_only_bytes,
                c.unsorted_gorilla_bytes,
                c.bytes_per_sample(),
                c.ratio_vs_raw(),
                c.crc32c,
                xray.round_trip_exact,
                xray.max_ulp_diff
            );
            push_histogram_json(&mut out, &c.histogram);
            out.push_str(",\"samples\":[");
            for (i, s) in xray.samples.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(
                    out,
                    "{{\"idx\":{},\"ts_ms\":{},\"value\":",
                    s.index, s.ts_ms
                );
                push_f64(&mut out, s.value);
                let _ = write!(
                    out,
                    ",\"dod_ms\":{},\"dod_bucket\":\"{}\",\"dod_bits\":{},\"xor_hex\":\"{}\",\"xor_bucket\":\"{}\",\"xor_leading\":{},\"xor_trailing\":{},\"xor_meaningful_bits\":{},\"xor_bits\":{},\"total_bits\":{}}}",
                    s.dod_ms,
                    s.dod_bucket,
                    s.dod_bits,
                    s.xor_hex,
                    s.xor_bucket,
                    s.xor_leading,
                    s.xor_trailing,
                    s.xor_meaningful_bits,
                    s.xor_bits,
                    s.total_bits
                );
            }
            out.push_str("]}");
            HttpResponse::json(200, "OK", out)
        }
    }
}

fn handle_watermarks(engine: &WatchdogEngine) -> HttpResponse {
    let wm = engine.watermarks();
    let mut out = String::from("{");
    match wm.global_watermark_ms {
        Some(v) => {
            let _ = write!(out, "\"global_watermark_ms\":{v}");
        }
        None => out.push_str("\"global_watermark_ms\":null"),
    }
    out.push_str(",\"holdback_partition\":");
    match wm.holdback_partition {
        Some(ref p) => push_escaped_str(&mut out, p),
        None => out.push_str("null"),
    }
    let _ = write!(
        out,
        ",\"allowed_lateness_ms\":{},\"grace_ms\":{},\"future_skew_ms\":{},\"partitions\":[",
        wm.allowed_lateness_ms, wm.grace_ms, wm.future_skew_ms
    );
    for (i, p) in wm.partitions.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"partition\":");
        push_escaped_str(&mut out, &p.partition);
        let _ = write!(
            out,
            ",\"max_event_ts_ms\":{},\"watermark_ms\":{},\"last_ingest_ts_ms\":{},\"samples\":{},\"late_samples\":{},\"future_rejected\":{}}}",
            p.max_event_ts_ms,
            p.watermark_ms,
            p.last_ingest_ts_ms,
            p.samples,
            p.late_samples,
            p.future_rejected
        );
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_windows(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let limit = parse_limit(req, 50, 500);
    let items = engine.windows(limit);
    let mut out = String::from("{\"windows\":[");
    for (i, w) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"series_key\":");
        push_escaped_str(&mut out, &w.series_key);
        let _ = write!(
            out,
            ",\"window_start_ms\":{},\"window_end_ms\":{},\"state\":\"{}\",\"count\":{},\"late_count\":{},\"sum\":",
            w.window_start_ms,
            w.window_end_ms,
            w.state.as_str(),
            w.count,
            w.late_count
        );
        push_f64(&mut out, w.sum);
        out.push_str(",\"mean\":");
        push_f64(&mut out, w.mean());
        out.push_str(",\"min\":");
        push_f64(&mut out, w.min);
        out.push_str(",\"max\":");
        push_f64(&mut out, w.max);
        out.push('}');
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_late_events(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let limit = parse_limit(req, 50, 500);
    let items = engine.late_events(limit);
    let mut out = String::from("{\"late_events\":[");
    for (i, e) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"seq\":{},\"series_key\":", e.seq);
        push_escaped_str(&mut out, &e.series_key);
        out.push_str(",\"partition\":");
        push_escaped_str(&mut out, &e.partition);
        let _ = write!(
            out,
            ",\"event_ts_ms\":{},\"ingest_ts_ms\":{},\"watermark_at_arrival_ms\":{},\"lateness_ms\":{},\"window_start_ms\":{},\"reason\":\"{}\",\"value\":",
            e.event_ts_ms,
            e.ingest_ts_ms,
            e.watermark_at_arrival_ms,
            e.lateness_ms,
            e.window_start_ms,
            e.reason
        );
        push_f64(&mut out, e.value);
        out.push('}');
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_accounting(engine: &WatchdogEngine) -> HttpResponse {
    let a = engine.accounting();
    let mut out = String::new();
    push_accounting_json(&mut out, &a);
    HttpResponse::json(200, "OK", out)
}

fn handle_stats(engine: &WatchdogEngine) -> HttpResponse {
    let s = engine.stats();
    let c = &s.compression;
    let mut out = String::from("{");
    let _ = write!(
        out,
        "\"version\":\"{}\",\"uptime_secs\":{},\"active_series\":{},\"max_series\":{},\"active_windows\":{},\"side_output_buffered\":{},\"late_policy\":\"{}\",\"http_requests_total\":{},\"http_errors_total\":{},\"accounting\":",
        s.version,
        s.uptime_secs,
        s.active_series,
        s.max_series,
        s.active_windows,
        s.side_output_buffered,
        s.late_policy,
        s.http_requests_total,
        s.http_errors_total
    );
    push_accounting_json(&mut out, &s.accounting);
    let _ = write!(
        out,
        ",\"compression\":{{\"sealed_chunks\":{},\"sealed_samples\":{},\"compressed_bytes\":{},\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"ooo_penalty_ratio\":{:.4},\"histogram\":",
        c.sealed_chunks,
        c.sealed_samples,
        c.compressed_bytes,
        c.raw_bytes,
        c.delta_only_bytes,
        c.unsorted_gorilla_bytes,
        c.bytes_per_sample,
        c.ratio_vs_raw,
        c.ooo_penalty_ratio
    );
    push_histogram_json(&mut out, &c.histogram);
    out.push_str("}}");
    HttpResponse::json(200, "OK", out)
}

fn push_accounting_json(out: &mut String, a: &crate::core::accounting::AccountingSnapshot) {
    let _ = write!(
        out,
        "{{\"ingested\":{},\"accepted\":{},\"rolled_up\":{},\"side_output\":{},\"late_dropped\":{},\"shed\":{},\"quarantined\":{},\"deduped\":{},\"invalid\":{},\"drift\":{}}}",
        a.ingested,
        a.accepted,
        a.rolled_up,
        a.side_output,
        a.late_dropped,
        a.shed,
        a.quarantined,
        a.deduped,
        a.invalid,
        a.drift
    );
}

fn push_histogram_json(out: &mut String, h: &crate::gorilla::codec::BitHistogram) {
    let _ = write!(
        out,
        "{{\"dod_raw_first\":{},\"dod_zero\":{},\"dod_7b\":{},\"dod_9b\":{},\"dod_12b\":{},\"dod_32b\":{},\"dod_64b\":{},\"xor_raw_first\":{},\"xor_zero\":{},\"xor_reuse\":{},\"xor_new\":{}}}",
        h.dod_raw_first,
        h.dod_zero,
        h.dod_7b,
        h.dod_9b,
        h.dod_12b,
        h.dod_32b,
        h.dod_64b,
        h.xor_raw_first,
        h.xor_zero,
        h.xor_reuse,
        h.xor_new
    );
}

fn format_batch_result(res: &BatchResult) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"accepted\":{},\"deduped\":{},\"side_output\":{},\"late_dropped\":{},\"quarantined\":{},\"invalid\":{},\"errors\":[",
        res.accepted, res.deduped, res.side_output, res.late_dropped, res.quarantined, res.invalid
    );
    for (i, err) in res.errors.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        push_escaped_str(&mut out, err);
    }
    out.push_str("]}");
    out
}

fn parse_limit(req: &HttpRequest, default: usize, max: usize) -> usize {
    req.query
        .get("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .map(|n| n.clamp(1, max))
        .unwrap_or(default)
}

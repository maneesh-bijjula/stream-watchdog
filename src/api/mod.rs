//! HTTP route dispatch and deterministic JSON serialization (zero deps).

use crate::core::json::{parse as parse_json, push_escaped_str, push_f64, JsonValue};
use crate::core::line::{parse_line, RawPoint};
use crate::engine::{now_ms, BatchResult, WatchdogEngine};
use crate::ingest::http::{HttpRequest, HttpResponse};
use crate::replay::{inject_scenario_live, run_ab_replay, ReplayOutcome, SCENARIOS};
use crate::watchdog::policy::{RuleMode, WatchdogRule};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::{Component, Path, PathBuf};

pub fn route(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let path = req.path.as_str();
    match (req.method.as_str(), path) {
        ("GET", "/") => {
            if let Some(ref static_dir) = engine.config.static_dir {
                if let Some(resp) = serve_static_asset(static_dir, "index.html") {
                    return resp;
                }
            }
            let s = engine.stats();
            let mut out = String::from("{");
            let _ = write!(
                out,
                "\"service\":\"stream-watchdog\",\"version\":\"{}\",\"status\":\"ok\",\"active_series\":{},\"sealed_chunks\":{},\"drift\":{},\"endpoints\":[\"/healthz\",\"/readyz\",\"/v1/events\",\"/v1/ingest/points\",\"/v1/ingest/line\",\"/v1/query/range\",\"/v1/series\",\"/v1/chunks\",\"/v1/chunks/{{id}}/xray\",\"/v1/watermarks\",\"/v1/windows\",\"/v1/revisions\",\"/v1/late-events\",\"/v1/watchdog/report\",\"/v1/watchdog/rules\",\"/v1/watchdog/shadow\",\"/v1/watchdog/recommendations/prometheus\",\"/v1/replay/scenarios\",\"/v1/replay/scenario\",\"/v1/replay/ab\",\"/v1/segments\",\"/v1/segments/flush\",\"/v1/accounting\",\"/v1/stats\",\"/metrics\"]",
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
        ("GET", "/v1/revisions") => handle_revisions(req, engine),
        ("GET", "/v1/late-events") => handle_late_events(req, engine),
        ("GET", "/v1/watchdog/report") => handle_watchdog_report(engine),
        ("POST", "/v1/watchdog/rules") => handle_set_watchdog_rule(req, engine),
        ("POST", "/v1/watchdog/shadow") => handle_set_shadow_mode(req, engine),
        ("GET", "/v1/watchdog/recommendations/prometheus") => HttpResponse::text(
            200,
            "OK",
            "text/yaml; charset=utf-8",
            engine.prometheus_relabel_yaml(),
        ),
        ("GET", "/v1/segments") => handle_list_segments(engine),
        ("POST", "/v1/segments/flush") => handle_flush_segment(engine),
        ("GET", "/v1/replay/scenarios") => handle_list_scenarios(),
        ("POST", "/v1/replay/scenario") => handle_inject_scenario(req, engine),
        ("POST", "/v1/replay/ab") => handle_ab_replay(req),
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
        ("GET", p) if !p.starts_with("/v1/") && !p.starts_with("/metrics") => {
            if let Some(ref static_dir) = engine.config.static_dir {
                let rel = p.trim_start_matches('/');
                if let Some(resp) = serve_static_asset(static_dir, rel) {
                    return resp;
                }
                if !rel.contains('.') {
                    if let Some(resp) = serve_static_asset(static_dir, "index.html") {
                        return resp;
                    }
                }
            }
            HttpResponse::error(404, "Not Found", "route not found")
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
            None => return ingest_json_items(std::slice::from_ref(&parsed), engine),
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
            push_err(&mut parse_errors, "each point must be a JSON object");
            continue;
        };
        let metric = match obj.get("metric").and_then(JsonValue::as_str) {
            Some(m) => m.to_string(),
            None => {
                invalid_parse += 1;
                engine.record_invalid_input();
                push_err(&mut parse_errors, "point missing string field 'metric'");
                continue;
            }
        };
        let value = match obj.get("value").and_then(JsonValue::as_f64) {
            Some(v) => v,
            None => {
                invalid_parse += 1;
                engine.record_invalid_input();
                push_err(&mut parse_errors, "point missing numeric field 'value'");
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
                    push_err(&mut parse_errors, "field 'ts_ms' must be an integer");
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
                    push_err(&mut parse_errors, "field 'labels' must be an object");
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
    let status = if res.invalid > 0
        && res.accepted == 0
        && res.rolled_up == 0
        && res.side_output == 0
        && res.deduped == 0
        && res.shed == 0
        && res.quarantined == 0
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
    let status = if res.invalid > 0
        && res.accepted == 0
        && res.rolled_up == 0
        && res.side_output == 0
        && res.deduped == 0
        && res.shed == 0
        && res.quarantined == 0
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
            ",\"sample_count\":{},\"min_ts\":{},\"max_ts\":{},\"compressed_bytes\":{},\"chimp_bytes\":{},\"codec_winner\":\"{}\",\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"crc32c\":\"{:08x}\"}}",
            c.sample_count,
            c.zone.min_ts,
            c.zone.max_ts,
            c.compressed_bytes(),
            c.chimp_bytes,
            c.codec_winner(),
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
                ",\"sample_count\":{},\"bit_len\":{},\"compressed_bytes\":{},\"chimp_bytes\":{},\"codec_winner\":\"{}\",\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"crc32c\":\"{:08x}\",\"round_trip_exact\":{},\"max_ulp_diff\":{},\"histogram\":",
                c.sample_count,
                c.bit_len,
                c.compressed_bytes(),
                c.chimp_bytes,
                c.codec_winner(),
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
        ",\"allowed_lateness_ms\":{},\"grace_ms\":{},\"future_skew_ms\":{},\"poison_clock_threshold_ms\":{},\"idle_source_after_ms\":{},\"cohort_median_offset_ms\":{},\"poison_quarantined_count\":{},\"idle_evicted_count\":{},\"recommended_lateness_p95_ms\":{},\"recommended_lateness_p99_ms\":{},\"regret_curve\":[",
        wm.allowed_lateness_ms,
        wm.grace_ms,
        wm.future_skew_ms,
        wm.poison_clock_threshold_ms,
        wm.idle_source_after_ms,
        wm.cohort_median_offset_ms,
        wm.poison_quarantined_count,
        wm.idle_evicted_count,
        wm.recommended_lateness_p95_ms,
        wm.recommended_lateness_p99_ms
    );
    for (i, pt) in wm.regret_curve.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"allowed_lateness_ms\":{},\"completeness_pct\":{:.2},\"late_drop_pct\":{:.2}}}",
            pt.allowed_lateness_ms, pt.completeness_pct, pt.late_drop_pct
        );
    }
    out.push_str("],\"partitions\":[");
    for (i, p) in wm.partitions.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"partition\":");
        push_escaped_str(&mut out, &p.partition);
        let _ = write!(
            out,
            ",\"health\":\"{}\",\"median_offset_ms\":{},\"max_event_ts_ms\":{},\"watermark_ms\":{},\"last_ingest_ts_ms\":{},\"samples\":{},\"late_samples\":{},\"future_rejected\":{}}}",
            p.health.as_str(),
            p.median_offset_ms,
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
            ",\"window_start_ms\":{},\"window_end_ms\":{},\"state\":\"{}\",\"revision\":{},\"count\":{},\"late_count\":{},\"sum\":",
            w.window_start_ms,
            w.window_end_ms,
            w.state.as_str(),
            w.revision,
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
        out.push_str(",\"p50\":");
        push_f64(&mut out, w.p50);
        out.push_str(",\"p95\":");
        push_f64(&mut out, w.p95);
        out.push_str(",\"p99\":");
        push_f64(&mut out, w.p99);
        out.push('}');
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_revisions(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let limit = parse_limit(req, 50, 500);
    let items = engine.revisions(limit);
    let mut out = String::from("{\"revisions\":[");
    for (i, r) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"seq\":{},\"series_key\":", r.seq);
        push_escaped_str(&mut out, &r.series_key);
        out.push_str(",\"cause_partition\":");
        push_escaped_str(&mut out, &r.cause_partition);
        let _ = write!(
            out,
            ",\"window_start_ms\":{},\"window_end_ms\":{},\"revision\":{},\"prev_count\":{},\"new_count\":{},\"lateness_ms\":{},\"watermark_at_arrival_ms\":{},\"prev_sum\":",
            r.window_start_ms,
            r.window_end_ms,
            r.revision,
            r.prev_count,
            r.new_count,
            r.lateness_ms,
            r.watermark_at_arrival_ms
        );
        push_f64(&mut out, r.prev_sum);
        out.push_str(",\"new_sum\":");
        push_f64(&mut out, r.new_sum);
        out.push_str(",\"delta_value\":");
        push_f64(&mut out, r.delta_value);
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

fn handle_watchdog_report(engine: &WatchdogEngine) -> HttpResponse {
    let rep = engine.watchdog_report();
    let mut out = String::from("{");
    let _ = write!(
        out,
        "\"estimated_memory_bytes\":{},\"max_memory_bytes\":{},\"memory_breaker_open\":{},\"metrics\":[",
        rep.estimated_memory_bytes, rep.max_memory_bytes, rep.memory_breaker_open
    );
    for (i, m) in rep.metrics.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"metric\":");
        push_escaped_str(&mut out, &m.metric);
        let _ = write!(
            out,
            ",\"state\":\"{}\",\"active_series\":{},\"budget\":{},\"utilization_pct\":{:.2},\"full_series_hll_est\":{},\"shadow_dry_run_active\":{},\"shadow_projected_series\":{},\"shadow_reduction_pct\":{:.2},\"auto_rollup_label\":",
            m.state.as_str(),
            m.active_series,
            m.budget,
            m.utilization_pct,
            m.full_series_hll_est,
            m.shadow_dry_run_active,
            m.shadow_projected_series,
            m.shadow_reduction_pct
        );
        match m.auto_rollup_label {
            Some(ref k) => push_escaped_str(&mut out, k),
            None => out.push_str("null"),
        }
        out.push_str(",\"attributions\":[");
        for (j, a) in m.attributions.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            out.push_str("{\"label_key\":");
            push_escaped_str(&mut out, &a.label_key);
            let _ = write!(
                out,
                ",\"distinct_values_est\":{},\"series_without_label_est\":{},\"marginal_reduction_pct\":{:.2}}}",
                a.distinct_values_est, a.series_without_label_est, a.marginal_reduction_pct
            );
        }
        out.push_str("]}");
    }
    out.push_str("],\"tenants\":[");
    for (i, t) in rep.tenants.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"tenant\":");
        push_escaped_str(&mut out, &t.tenant);
        let _ = write!(
            out,
            ",\"active_series\":{},\"budget\":{},\"shed_total\":{},\"quarantined_total\":{}}}",
            t.active_series, t.budget, t.shed_total, t.quarantined_total
        );
    }
    out.push_str("],\"top_offenders\":[");
    for (i, h) in rep.top_offenders.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"item\":");
        push_escaped_str(&mut out, &h.item);
        let _ = write!(
            out,
            ",\"count\":{},\"max_error\":{}}}",
            h.count, h.max_error
        );
    }
    out.push_str("],\"rules\":[");
    for (i, r) in rep.rules.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"metric\":");
        push_escaped_str(&mut out, &r.metric);
        let _ = write!(out, ",\"mode\":\"{}\",\"drop_labels\":[", r.mode.as_str());
        for (j, k) in r.drop_labels.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            push_escaped_str(&mut out, k);
        }
        out.push_str("],\"series_budget\":");
        match r.series_budget {
            Some(b) => {
                let _ = write!(out, "{b}");
            }
            None => out.push_str("null"),
        }
        out.push('}');
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_set_watchdog_rule(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => return HttpResponse::error(400, "Bad Request", "invalid UTF-8"),
    };
    let val = match parse_json(text) {
        Ok(v) => v,
        Err(e) => return HttpResponse::error(400, "Bad Request", &format!("invalid JSON: {e}")),
    };
    let Some(obj) = val.as_object() else {
        return HttpResponse::error(400, "Bad Request", "expected JSON object");
    };
    let Some(metric) = obj.get("metric").and_then(JsonValue::as_str) else {
        return HttpResponse::error(400, "Bad Request", "missing 'metric'");
    };
    let drop_labels = obj
        .get("drop_labels")
        .and_then(JsonValue::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(JsonValue::as_str)
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mode = match obj.get("mode").and_then(JsonValue::as_str) {
        Some("shadow") => RuleMode::Shadow,
        _ => RuleMode::Enforce,
    };
    let series_budget = obj
        .get("series_budget")
        .and_then(JsonValue::as_i64)
        .filter(|&n| n > 0)
        .map(|n| n as usize);

    engine.set_watchdog_rule(WatchdogRule {
        metric: metric.to_string(),
        drop_labels,
        mode,
        series_budget,
    });
    HttpResponse::json(200, "OK", "{\"status\":\"rule_saved\"}".to_string())
}

fn handle_set_shadow_mode(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => return HttpResponse::error(400, "Bad Request", "invalid UTF-8"),
    };
    let val = match parse_json(text) {
        Ok(v) => v,
        Err(e) => return HttpResponse::error(400, "Bad Request", &format!("invalid JSON: {e}")),
    };
    let enabled = val
        .as_object()
        .and_then(|o| o.get("enabled"))
        .and_then(JsonValue::as_bool)
        .unwrap_or(false);
    engine.set_shadow_dry_run(enabled);
    HttpResponse::json(200, "OK", format!("{{\"shadow_dry_run\":{enabled}}}"))
}

fn handle_list_segments(engine: &WatchdogEngine) -> HttpResponse {
    let st = engine.stats().storage;
    let mut out = String::from("{");
    let _ = write!(
        out,
        "\"persistence_enabled\":{},\"segments_written\":{},\"wal_recovered_records\":{},\"wal_corrupt_frames\":{},\"wal_truncated_tail_bytes\":{},\"segments\":[",
        st.persistence_enabled,
        st.segments_written,
        st.wal_recovered_records,
        st.wal_corrupt_frames,
        st.wal_truncated_tail_bytes
    );
    for (i, seg) in st.recent_segments.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"segment_id\":{},\"chunk_count\":{},\"min_ts\":{},\"max_ts\":{},\"chunks_crc32c\":\"{:08x}\",\"index_crc32c\":\"{:08x}\",\"dict_crc32c\":\"{:08x}\"}}",
            seg.segment_id,
            seg.chunk_count,
            seg.min_ts,
            seg.max_ts,
            seg.chunks_crc32c,
            seg.index_crc32c,
            seg.dict_crc32c
        );
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_flush_segment(engine: &WatchdogEngine) -> HttpResponse {
    match engine.flush_segment() {
        Ok(Some(seg)) => HttpResponse::json(
            200,
            "OK",
            format!(
                "{{\"flushed\":true,\"segment_id\":{},\"chunk_count\":{}}}",
                seg.segment_id, seg.chunk_count
            ),
        ),
        Ok(None) => HttpResponse::json(200, "OK", "{\"flushed\":false}".to_string()),
        Err(e) => HttpResponse::error(500, "Internal Server Error", &e),
    }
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
        "\"version\":\"{}\",\"uptime_secs\":{},\"active_series\":{},\"max_series\":{},\"active_windows\":{},\"side_output_buffered\":{},\"revisions_buffered\":{},\"late_policy\":\"{}\",\"http_requests_total\":{},\"http_errors_total\":{},\"accounting\":",
        s.version,
        s.uptime_secs,
        s.active_series,
        s.max_series,
        s.active_windows,
        s.side_output_buffered,
        s.revisions_buffered,
        s.late_policy,
        s.http_requests_total,
        s.http_errors_total
    );
    push_accounting_json(&mut out, &s.accounting);
    let _ = write!(
        out,
        ",\"compression\":{{\"sealed_chunks\":{},\"sealed_samples\":{},\"compressed_bytes\":{},\"chimp_bytes\":{},\"raw_bytes\":{},\"delta_only_bytes\":{},\"unsorted_gorilla_bytes\":{},\"bytes_per_sample\":{:.4},\"chimp_bytes_per_sample\":{:.4},\"ratio_vs_raw\":{:.4},\"ooo_penalty_ratio\":{:.4},\"gorilla_wins\":{},\"chimp_wins\":{},\"codec_ties\":{},\"histogram\":",
        c.sealed_chunks,
        c.sealed_samples,
        c.compressed_bytes,
        c.chimp_bytes,
        c.raw_bytes,
        c.delta_only_bytes,
        c.unsorted_gorilla_bytes,
        c.bytes_per_sample,
        c.chimp_bytes_per_sample,
        c.ratio_vs_raw,
        c.ooo_penalty_ratio,
        c.gorilla_wins,
        c.chimp_wins,
        c.codec_ties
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
        "{{\"accepted\":{},\"rolled_up\":{},\"deduped\":{},\"side_output\":{},\"late_dropped\":{},\"shed\":{},\"quarantined\":{},\"invalid\":{},\"errors\":[",
        res.accepted,
        res.rolled_up,
        res.deduped,
        res.side_output,
        res.late_dropped,
        res.shed,
        res.quarantined,
        res.invalid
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

fn push_err(errors: &mut Vec<String>, msg: &str) {
    if errors.len() < 16 {
        errors.push(msg.to_string());
    }
}

fn parse_limit(req: &HttpRequest, default: usize, max: usize) -> usize {
    req.query
        .get("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .map(|n| n.clamp(1, max))
        .unwrap_or(default)
}

pub fn render_sse_snapshot(engine: &WatchdogEngine) -> String {
    let s = engine.stats();
    let a = s.accounting;
    let c = s.compression;
    let w = s.watermarks;
    format!(
        "{{\"ts_ms\":{},\"active_series\":{},\"ingested\":{},\"accepted\":{},\"rolled_up\":{},\"side_output\":{},\"shed\":{},\"quarantined\":{},\"deduped\":{},\"drift\":{},\"gorilla_bps\":{:.4},\"chimp_bps\":{:.4},\"poison_quarantined\":{},\"idle_evicted\":{},\"revisions\":{},\"global_watermark_ms\":{}}}",
        now_ms(),
        s.active_series,
        a.ingested,
        a.accepted,
        a.rolled_up,
        a.side_output,
        a.shed,
        a.quarantined,
        a.deduped,
        a.drift,
        c.bytes_per_sample,
        c.chimp_bytes_per_sample,
        w.poison_quarantined_count,
        w.idle_evicted_count,
        s.revisions_buffered,
        w.global_watermark_ms
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".to_string())
    )
}

fn handle_list_scenarios() -> HttpResponse {
    let mut out = String::from("{\"scenarios\":[");
    for (i, (id, desc)) in SCENARIOS.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"id\":");
        push_escaped_str(&mut out, id);
        out.push_str(",\"description\":");
        push_escaped_str(&mut out, desc);
        out.push('}');
    }
    out.push_str("]}");
    HttpResponse::json(200, "OK", out)
}

fn handle_inject_scenario(req: &HttpRequest, engine: &WatchdogEngine) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => return HttpResponse::error(400, "Bad Request", "invalid UTF-8"),
    };
    let val = match parse_json(text) {
        Ok(v) => v,
        Err(e) => return HttpResponse::error(400, "Bad Request", &format!("invalid JSON: {e}")),
    };
    let Some(scenario) = val
        .as_object()
        .and_then(|o| o.get("scenario"))
        .and_then(JsonValue::as_str)
    else {
        return HttpResponse::error(400, "Bad Request", "missing 'scenario'");
    };
    match inject_scenario_live(engine, scenario) {
        Ok(count) => HttpResponse::json(
            200,
            "OK",
            format!("{{\"scenario\":\"{scenario}\",\"points_injected\":{count}}}"),
        ),
        Err(e) => HttpResponse::error(400, "Bad Request", &e),
    }
}

fn handle_ab_replay(req: &HttpRequest) -> HttpResponse {
    let text = match std::str::from_utf8(&req.body) {
        Ok(s) => s,
        Err(_) => return HttpResponse::error(400, "Bad Request", "invalid UTF-8"),
    };
    let val = match parse_json(text) {
        Ok(v) => v,
        Err(e) => return HttpResponse::error(400, "Bad Request", &format!("invalid JSON: {e}")),
    };
    let Some(obj) = val.as_object() else {
        return HttpResponse::error(400, "Bad Request", "expected JSON object");
    };
    let scenario = obj
        .get("scenario")
        .and_then(JsonValue::as_str)
        .unwrap_or("ntp-poison-clock");
    let policy_a = obj
        .get("policy_a")
        .and_then(JsonValue::as_str)
        .unwrap_or("naive_watermark");
    let policy_b = obj
        .get("policy_b")
        .and_then(JsonValue::as_str)
        .unwrap_or("guarded_watermark");

    match run_ab_replay(scenario, policy_a, policy_b) {
        Ok(res) => {
            let mut out = String::from("{\"scenario\":");
            push_escaped_str(&mut out, &res.scenario);
            let _ = write!(out, ",\"points_replayed\":{},\"a\":", res.points_replayed);
            push_replay_outcome(&mut out, &res.a);
            out.push_str(",\"b\":");
            push_replay_outcome(&mut out, &res.b);
            out.push('}');
            HttpResponse::json(200, "OK", out)
        }
        Err(e) => HttpResponse::error(400, "Bad Request", &e),
    }
}

fn push_replay_outcome(out: &mut String, r: &ReplayOutcome) {
    out.push_str("{\"policy\":");
    push_escaped_str(out, &r.policy);
    let _ = write!(
        out,
        ",\"duration_ms\":{:.2},\"ingested\":{},\"accepted\":{},\"rolled_up\":{},\"side_output\":{},\"late_dropped\":{},\"shed\":{},\"quarantined\":{},\"deduped\":{},\"invalid\":{},\"drift\":{},\"active_series\":{},\"poison_quarantined\":{},\"idle_evicted\":{},\"revisions_emitted\":{},\"gorilla_bytes\":{},\"chimp_bytes\":{},\"codec_winner\":\"{}\",\"watermark_delta_from_now_ms\":{}}}",
        r.duration_ms,
        r.ingested,
        r.accepted,
        r.rolled_up,
        r.side_output,
        r.late_dropped,
        r.shed,
        r.quarantined,
        r.deduped,
        r.invalid,
        r.drift,
        r.active_series,
        r.poison_quarantined,
        r.idle_evicted,
        r.revisions_emitted,
        r.gorilla_bytes,
        r.chimp_bytes,
        r.codec_winner,
        r.watermark_delta_from_now_ms
    );
}

fn serve_static_asset(root: &str, rel_path: &str) -> Option<HttpResponse> {
    let rel = Path::new(rel_path);
    if rel.is_absolute()
        || rel.components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return None;
    }
    let root_canon = fs::canonicalize(root).ok()?;
    let target: PathBuf = root_canon.join(rel);
    let target_canon = fs::canonicalize(target).ok()?;
    if !target_canon.starts_with(&root_canon) || !target_canon.is_file() {
        return None;
    }
    let bytes = fs::read(&target_canon).ok()?;
    let content_type = match target_canon.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") | Some("mjs") => "application/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        Some("json") => "application/json; charset=utf-8",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    };
    Some(HttpResponse {
        status: 200,
        reason: "OK",
        content_type,
        body: bytes,
    })
}

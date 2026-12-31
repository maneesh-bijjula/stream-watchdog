//! Core thread-safe `WatchdogEngine` coordinating ingestion, validation,
//! deduplication, watermarks, tumbling windows, Gorilla chunks, and accounting.

use crate::core::accounting::{Accounting, AccountingSnapshot, Outcome};
use crate::core::config::{Config, LatePolicy};
use crate::core::hash::{canonicalize_series, hash_bytes};
use crate::core::line::RawPoint;
use crate::gorilla::codec::{decode_chunk, inspect_chunk_xray, BitHistogram, ChunkXray, Sample};
use crate::gorilla::series_buffer::{SealedChunkRecord, SeriesBuffer};
use crate::watermark::dedup::DedupRing;
use crate::watermark::tracker::{ArrivalClass, WatermarkSnapshot, WatermarkTracker};
use crate::watermark::window::{LateEventInput, LateEventRecord, WindowBucket, WindowEngine};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

#[inline]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Default)]
pub struct BatchResult {
    pub accepted: u64,
    pub deduped: u64,
    pub side_output: u64,
    pub late_dropped: u64,
    pub quarantined: u64,
    pub invalid: u64,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SeriesInfo {
    pub series_id: u64,
    pub series_key: String,
    pub metric: String,
    pub hot_samples: usize,
    pub overlay_samples: usize,
    pub total_accepted: u64,
}

#[derive(Debug, Clone)]
pub struct RangePoint {
    pub ts_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct RangeQueryResult {
    pub series_key: String,
    pub chunks_scanned: usize,
    pub chunks_pruned: usize,
    pub raw_points_decoded: usize,
    pub points: Vec<RangePoint>,
}

#[derive(Debug, Clone)]
pub struct CompressionStats {
    pub sealed_chunks: usize,
    pub sealed_samples: u64,
    pub compressed_bytes: u64,
    pub raw_bytes: u64,
    pub delta_only_bytes: u64,
    pub unsorted_gorilla_bytes: u64,
    pub bytes_per_sample: f64,
    pub ratio_vs_raw: f64,
    pub ooo_penalty_ratio: f64,
    pub histogram: BitHistogram,
}

#[derive(Debug, Clone)]
pub struct EngineStats {
    pub version: &'static str,
    pub uptime_secs: u64,
    pub active_series: usize,
    pub max_series: usize,
    pub active_windows: usize,
    pub side_output_buffered: usize,
    pub late_policy: &'static str,
    pub accounting: AccountingSnapshot,
    pub compression: CompressionStats,
    pub watermarks: WatermarkSnapshot,
    pub http_requests_total: u64,
    pub http_errors_total: u64,
}

struct EngineState {
    series: HashMap<u64, SeriesBuffer>,
    key_to_id: HashMap<String, u64>,
    sealed_chunks: VecDeque<SealedChunkRecord>,
    chunks_by_id: HashMap<u64, SealedChunkRecord>,
    next_chunk_id: u64,
    dedup: DedupRing,
    watermarks: WatermarkTracker,
    windows: WindowEngine,
    sealed_samples_total: u64,
    compressed_bytes_total: u64,
    raw_bytes_total: u64,
    delta_only_bytes_total: u64,
    unsorted_gorilla_bytes_total: u64,
    histogram_total: BitHistogram,
}

pub struct WatchdogEngine {
    pub config: Config,
    started_at_ms: i64,
    accounting: Accounting,
    state: RwLock<EngineState>,
    http_requests_total: AtomicU64,
    http_errors_total: AtomicU64,
    ready: AtomicBool,
}

impl WatchdogEngine {
    pub fn new(config: Config) -> Arc<Self> {
        let dedup = DedupRing::new(config.dedup_cap);
        let watermarks = WatermarkTracker::new(
            config.allowed_lateness_ms,
            config.grace_ms,
            config.future_skew_ms,
        );
        let windows = WindowEngine::new(
            config.window_ms,
            config.grace_ms,
            config.max_series.saturating_mul(4).clamp(1_024, 64_000),
            config.side_output_cap,
        );
        Arc::new(Self {
            config,
            started_at_ms: now_ms(),
            accounting: Accounting::default(),
            state: RwLock::new(EngineState {
                series: HashMap::new(),
                key_to_id: HashMap::new(),
                sealed_chunks: VecDeque::new(),
                chunks_by_id: HashMap::new(),
                next_chunk_id: 1,
                dedup,
                watermarks,
                windows,
                sealed_samples_total: 0,
                compressed_bytes_total: 0,
                raw_bytes_total: 0,
                delta_only_bytes_total: 0,
                unsorted_gorilla_bytes_total: 0,
                histogram_total: BitHistogram::default(),
            }),
            http_requests_total: AtomicU64::new(0),
            http_errors_total: AtomicU64::new(0),
            ready: AtomicBool::new(true),
        })
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn record_http_request(&self, is_error: bool) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        if is_error {
            self.http_errors_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn ingest_batch(&self, points: Vec<RawPoint>, ingest_ts_ms: i64) -> BatchResult {
        let mut res = BatchResult::default();
        let mut st = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        for pt in points {
            if !pt.value.is_finite() {
                res.invalid += 1;
                self.accounting.record(Outcome::Invalid);
                push_capped_err(&mut res.errors, "non-finite value rejected".to_string());
                continue;
            }
            let canon = match canonicalize_series(&pt.metric, &pt.labels) {
                Ok(c) => c,
                Err(e) => {
                    res.invalid += 1;
                    self.accounting.record(Outcome::Invalid);
                    push_capped_err(&mut res.errors, e);
                    continue;
                }
            };
            let event_ts_ms = pt.ts_ms.unwrap_or(ingest_ts_ms);
            let partition = pt
                .partition
                .as_deref()
                .or_else(|| canon.labels.get("partition").map(String::as_str))
                .unwrap_or("default");

            // Check duplicate/retry suppression prior to watermark/storage mutation.
            if st.dedup.check_and_insert(canon.id, event_ts_ms) {
                res.deduped += 1;
                self.accounting.record(Outcome::Deduped);
                continue;
            }

            // Enforce max active series guard (quarantine new series creation when full).
            if !st.series.contains_key(&canon.id) && st.series.len() >= self.config.max_series {
                res.quarantined += 1;
                self.accounting.record(Outcome::Quarantined);
                continue;
            }

            let arrival = st.watermarks.observe(partition, event_ts_ms, ingest_ts_ms);
            if let Some(global_wm) = st.watermarks.global_watermark() {
                st.windows.advance_watermark(global_wm);
            }

            match arrival {
                ArrivalClass::FutureSkewRejected { skew_ms } => {
                    res.invalid += 1;
                    self.accounting.record(Outcome::Invalid);
                    push_capped_err(
                        &mut res.errors,
                        format!(
                            "future timestamp skew rejected (+{}ms on partition '{partition}')",
                            skew_ms
                        ),
                    );
                }
                ArrivalClass::LatePastGrace {
                    lateness_ms,
                    watermark_ms,
                } => match self.config.late_policy {
                    LatePolicy::SideOutput => {
                        st.windows.record_side_output(LateEventInput {
                            series_key: canon.key,
                            partition: partition.to_string(),
                            event_ts_ms,
                            ingest_ts_ms,
                            watermark_at_arrival_ms: watermark_ms,
                            lateness_ms,
                            value: pt.value,
                            reason: "late_past_grace",
                        });
                        res.side_output += 1;
                        self.accounting.record(Outcome::SideOutput);
                    }
                    LatePolicy::DropAndCount => {
                        res.late_dropped += 1;
                        self.accounting.record(Outcome::LateDropped);
                    }
                },
                ArrivalClass::OnTime | ArrivalClass::LateWithinGrace { .. } => {
                    let is_late = matches!(arrival, ArrivalClass::LateWithinGrace { .. });
                    let series_id = canon.id;
                    let series_key = canon.key.clone();
                    let metric = canon.metric.clone();

                    st.windows
                        .add_sample(series_id, &series_key, event_ts_ms, pt.value, is_late);
                    st.key_to_id.entry(series_key.clone()).or_insert(series_id);

                    let maybe_sealed = {
                        let buf = st.series.entry(series_id).or_insert_with(|| {
                            SeriesBuffer::new(
                                series_id,
                                series_key.clone(),
                                metric.clone(),
                                self.config.chunk_capacity,
                            )
                        });
                        buf.push(
                            Sample {
                                ts_ms: event_ts_ms,
                                value: pt.value,
                            },
                            self.config.chunk_capacity,
                            self.config.ooo_buffer_cap,
                        )
                    };

                    match maybe_sealed {
                        Ok(Some(chunk)) => {
                            self.store_sealed_chunk(&mut st, series_id, series_key, metric, chunk);
                            res.accepted += 1;
                            self.accounting.record(Outcome::Accepted);
                        }
                        Ok(None) => {
                            res.accepted += 1;
                            self.accounting.record(Outcome::Accepted);
                        }
                        Err(e) => {
                            res.invalid += 1;
                            self.accounting.record(Outcome::Invalid);
                            push_capped_err(&mut res.errors, e);
                        }
                    }
                }
            }
        }
        res
    }

    pub fn record_invalid_input(&self) {
        self.accounting.record(Outcome::Invalid);
    }

    /// Forces sealing of all non-empty hot-head buffers (useful for tests/shutdown/inspection).
    pub fn flush_all(&self) -> usize {
        let mut st = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ids: Vec<u64> = st
            .series
            .iter()
            .filter_map(|(&id, b)| if b.hot_len() > 0 { Some(id) } else { None })
            .collect();
        let mut flushed = 0usize;
        for id in ids {
            let sealed = {
                let buf = match st.series.get_mut(&id) {
                    Some(b) => b,
                    None => continue,
                };
                match buf.seal() {
                    Ok(chunk) => Some((buf.series_key.clone(), buf.metric.clone(), chunk)),
                    Err(_) => None,
                }
            };
            if let Some((series_key, metric, chunk)) = sealed {
                self.store_sealed_chunk(&mut st, id, series_key, metric, chunk);
                flushed += 1;
            }
        }
        flushed
    }

    fn store_sealed_chunk(
        &self,
        st: &mut EngineState,
        series_id: u64,
        series_key: String,
        metric: String,
        chunk: crate::gorilla::codec::GorillaChunk,
    ) {
        let chunk_id = st.next_chunk_id;
        st.next_chunk_id += 1;

        st.sealed_samples_total += u64::from(chunk.sample_count);
        st.compressed_bytes_total += chunk.compressed_bytes() as u64;
        st.raw_bytes_total += chunk.raw_bytes as u64;
        st.delta_only_bytes_total += chunk.delta_only_bytes as u64;
        st.unsorted_gorilla_bytes_total += chunk.unsorted_gorilla_bytes as u64;
        add_histogram(&mut st.histogram_total, &chunk.histogram);

        let rec = SealedChunkRecord {
            chunk_id,
            series_id,
            series_key,
            metric,
            chunk,
        };
        if st.sealed_chunks.len() >= self.config.max_chunks_retained {
            if let Some(old) = st.sealed_chunks.pop_front() {
                st.chunks_by_id.remove(&old.chunk_id);
            }
        }
        st.chunks_by_id.insert(chunk_id, rec.clone());
        st.sealed_chunks.push_back(rec);
    }

    pub fn query_range(
        &self,
        series_key: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: Option<i64>,
        agg: &str,
    ) -> Result<RangeQueryResult, String> {
        if end_ms < start_ms {
            return Err("end_ms must be >= start_ms".to_string());
        }
        let st = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let series_id = st
            .key_to_id
            .get(series_key)
            .copied()
            .unwrap_or_else(|| hash_bytes(series_key.as_bytes()));

        let mut raw_samples = Vec::new();
        let mut chunks_scanned = 0usize;
        let mut chunks_pruned = 0usize;

        for rec in &st.sealed_chunks {
            if rec.series_id != series_id {
                continue;
            }
            if rec.chunk.zone.max_ts < start_ms || rec.chunk.zone.min_ts > end_ms {
                chunks_pruned += 1;
                continue;
            }
            chunks_scanned += 1;
            let decoded = decode_chunk(&rec.chunk)?;
            for s in decoded {
                if s.ts_ms >= start_ms && s.ts_ms <= end_ms {
                    raw_samples.push(s);
                }
            }
        }

        if let Some(buf) = st.series.get(&series_id) {
            buf.collect_in_memory(start_ms, end_ms, &mut raw_samples);
        }

        raw_samples.sort_by_key(|s| s.ts_ms);
        let raw_points_decoded = raw_samples.len();

        let points = match step_ms.filter(|&s| s > 0) {
            None => raw_samples
                .into_iter()
                .map(|s| RangePoint {
                    ts_ms: s.ts_ms,
                    value: s.value,
                })
                .collect(),
            Some(step) => downsample(&raw_samples, step, agg)?,
        };

        Ok(RangeQueryResult {
            series_key: series_key.to_string(),
            chunks_scanned,
            chunks_pruned,
            raw_points_decoded,
            points,
        })
    }

    pub fn list_series(&self, limit: usize) -> Vec<SeriesInfo> {
        let st = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut items: Vec<SeriesInfo> = st
            .series
            .values()
            .map(|b| SeriesInfo {
                series_id: b.series_id,
                series_key: b.series_key.clone(),
                metric: b.metric.clone(),
                hot_samples: b.hot_len(),
                overlay_samples: b.overlay_len(),
                total_accepted: b.total_accepted,
            })
            .collect();
        items.sort_by_key(|a| std::cmp::Reverse(a.total_accepted));
        items.truncate(limit);
        items
    }

    pub fn list_chunks(&self, limit: usize) -> Vec<SealedChunkRecord> {
        let st = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.sealed_chunks.iter().rev().take(limit).cloned().collect()
    }

    pub fn chunk_xray(
        &self,
        chunk_id: u64,
    ) -> Result<Option<(SealedChunkRecord, ChunkXray)>, String> {
        let rec = {
            let st = self
                .state
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.chunks_by_id.get(&chunk_id).cloned()
        };
        let Some(rec) = rec else {
            return Ok(None);
        };
        let xray = inspect_chunk_xray(&rec.chunk)?;
        Ok(Some((rec, xray)))
    }

    pub fn watermarks(&self) -> WatermarkSnapshot {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .watermarks
            .snapshot()
    }

    pub fn windows(&self, limit: usize) -> Vec<WindowBucket> {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .windows
            .recent_windows(limit)
    }

    pub fn late_events(&self, limit: usize) -> Vec<LateEventRecord> {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .windows
            .recent_late_events(limit)
    }

    pub fn accounting(&self) -> AccountingSnapshot {
        self.accounting.snapshot()
    }

    pub fn stats(&self) -> EngineStats {
        let st = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let bytes_per_sample = if st.sealed_samples_total == 0 {
            0.0
        } else {
            st.compressed_bytes_total as f64 / st.sealed_samples_total as f64
        };
        let ratio_vs_raw = if st.compressed_bytes_total == 0 {
            0.0
        } else {
            st.raw_bytes_total as f64 / st.compressed_bytes_total as f64
        };
        let ooo_penalty_ratio = if st.compressed_bytes_total == 0 {
            1.0
        } else {
            st.unsorted_gorilla_bytes_total as f64 / st.compressed_bytes_total as f64
        };

        EngineStats {
            version: env!("CARGO_PKG_VERSION"),
            uptime_secs: now_ms().saturating_sub(self.started_at_ms).max(0) as u64 / 1_000,
            active_series: st.series.len(),
            max_series: self.config.max_series,
            active_windows: st.windows.active_window_count(),
            side_output_buffered: st.windows.side_output_len(),
            late_policy: self.config.late_policy.as_str(),
            accounting: self.accounting.snapshot(),
            compression: CompressionStats {
                sealed_chunks: st.sealed_chunks.len(),
                sealed_samples: st.sealed_samples_total,
                compressed_bytes: st.compressed_bytes_total,
                raw_bytes: st.raw_bytes_total,
                delta_only_bytes: st.delta_only_bytes_total,
                unsorted_gorilla_bytes: st.unsorted_gorilla_bytes_total,
                bytes_per_sample,
                ratio_vs_raw,
                ooo_penalty_ratio,
                histogram: st.histogram_total.clone(),
            },
            watermarks: st.watermarks.snapshot(),
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_errors_total: self.http_errors_total.load(Ordering::Relaxed),
        }
    }

    pub fn render_prometheus_metrics(&self) -> String {
        let s = self.stats();
        let a = s.accounting;
        let c = s.compression;
        let wm_ms = s.watermarks.global_watermark_ms.unwrap_or(0);
        let mut out = String::with_capacity(2048);
        out.push_str(
            "# HELP watchdog_samples_total Samples grouped by terminal accounting outcome.\n",
        );
        out.push_str("# TYPE watchdog_samples_total counter\n");
        push_counter(&mut out, "watchdog_samples_total", "accepted", a.accepted);
        push_counter(&mut out, "watchdog_samples_total", "rolled_up", a.rolled_up);
        push_counter(
            &mut out,
            "watchdog_samples_total",
            "side_output",
            a.side_output,
        );
        push_counter(
            &mut out,
            "watchdog_samples_total",
            "late_dropped",
            a.late_dropped,
        );
        push_counter(&mut out, "watchdog_samples_total", "shed", a.shed);
        push_counter(
            &mut out,
            "watchdog_samples_total",
            "quarantined",
            a.quarantined,
        );
        push_counter(&mut out, "watchdog_samples_total", "deduped", a.deduped);
        push_counter(&mut out, "watchdog_samples_total", "invalid", a.invalid);

        out.push_str("# HELP watchdog_accounting_drift Conservation invariant drift (expected 0 at quiescence).\n");
        out.push_str("# TYPE watchdog_accounting_drift gauge\n");
        out.push_str(&format!("watchdog_accounting_drift {}\n", a.drift));

        out.push_str("# HELP watchdog_active_series Active telemetry series currently tracked.\n");
        out.push_str("# TYPE watchdog_active_series gauge\n");
        out.push_str(&format!("watchdog_active_series {}\n", s.active_series));

        out.push_str("# HELP watchdog_global_watermark_ms Global event-time watermark epoch ms.\n");
        out.push_str("# TYPE watchdog_global_watermark_ms gauge\n");
        out.push_str(&format!("watchdog_global_watermark_ms {}\n", wm_ms));

        out.push_str(
            "# HELP watchdog_gorilla_bytes_per_sample Average Gorilla bytes per sealed sample.\n",
        );
        out.push_str("# TYPE watchdog_gorilla_bytes_per_sample gauge\n");
        out.push_str(&format!(
            "watchdog_gorilla_bytes_per_sample {:.4}\n",
            c.bytes_per_sample
        ));

        out.push_str(
            "# HELP watchdog_gorilla_ratio_vs_raw Raw bytes divided by Gorilla compressed bytes.\n",
        );
        out.push_str("# TYPE watchdog_gorilla_ratio_vs_raw gauge\n");
        out.push_str(&format!(
            "watchdog_gorilla_ratio_vs_raw {:.4}\n",
            c.ratio_vs_raw
        ));

        out.push_str("# HELP watchdog_sealed_chunks_total Retained immutable Gorilla chunks.\n");
        out.push_str("# TYPE watchdog_sealed_chunks_total gauge\n");
        out.push_str(&format!(
            "watchdog_sealed_chunks_total {}\n",
            c.sealed_chunks
        ));

        out.push_str("# HELP watchdog_http_requests_total HTTP requests served.\n");
        out.push_str("# TYPE watchdog_http_requests_total counter\n");
        out.push_str(&format!(
            "watchdog_http_requests_total {}\n",
            s.http_requests_total
        ));
        out.push_str("# HELP watchdog_http_errors_total HTTP error responses (4xx/5xx).\n");
        out.push_str("# TYPE watchdog_http_errors_total counter\n");
        out.push_str(&format!(
            "watchdog_http_errors_total {}\n",
            s.http_errors_total
        ));
        out
    }

    /// Generates one deterministic synthetic telemetry tick for live demo deployments.
    pub fn emit_demo_tick(&self, tick: u64) {
        let now = now_ms();
        let mut batch = Vec::with_capacity(12);
        let partitions = ["us-west-1a", "us-east-1b", "eu-central-1a"];
        for (idx, part) in partitions.iter().enumerate() {
            let mut labels = BTreeMap::new();
            labels.insert("region".to_string(), (*part).to_string());
            labels.insert("service".to_string(), "checkout-api".to_string());
            labels.insert("partition".to_string(), (*part).to_string());
            let phase = (tick as f64) * 0.25 + (idx as f64);
            let latency = (18.0 + phase.sin() * 4.5).round() * 0.5 + 10.0;
            // Mild out-of-order jitter on every 5th tick.
            let skew = if tick % 5 == 0 && idx == 1 {
                -1_800
            } else {
                -(idx as i64 * 120)
            };
            batch.push(RawPoint {
                metric: "http.server.latency_ms".to_string(),
                labels: labels.clone(),
                value: latency,
                ts_ms: Some(now + skew),
                partition: Some((*part).to_string()),
            });
            // Steady counter-like gauge illustrating 1-bit XOR=0 efficiency.
            let cpu = if tick % 6 == 0 { 42.5 } else { 42.0 };
            batch.push(RawPoint {
                metric: "k8s.pod.cpu_pct".to_string(),
                labels,
                value: cpu,
                ts_ms: Some(now - idx as i64 * 50),
                partition: Some((*part).to_string()),
            });
        }
        // Inject an occasional late-past-grace event so side-output stays populated.
        if tick % 12 == 0 {
            let mut labels = BTreeMap::new();
            labels.insert("region".to_string(), "eu-central-1a".to_string());
            labels.insert("service".to_string(), "checkout-api".to_string());
            labels.insert("partition".to_string(), "eu-central-1a".to_string());
            batch.push(RawPoint {
                metric: "http.server.latency_ms".to_string(),
                labels,
                value: 63.25,
                ts_ms: Some(now - self.config.allowed_lateness_ms - self.config.grace_ms - 4_000),
                partition: Some("eu-central-1a".to_string()),
            });
        }
        // Occasional retry duplicate.
        if tick % 10 == 0 {
            if let Some(first) = batch.first().cloned() {
                batch.push(first);
            }
        }
        self.ingest_batch(batch, now);
    }
}

fn push_capped_err(errors: &mut Vec<String>, msg: String) {
    if errors.len() < 16 {
        errors.push(msg);
    }
}

fn push_counter(out: &mut String, name: &str, outcome: &str, val: u64) {
    out.push_str(&format!("{name}{{outcome=\"{outcome}\"}} {val}\n"));
}

fn add_histogram(dst: &mut BitHistogram, src: &BitHistogram) {
    dst.dod_raw_first += src.dod_raw_first;
    dst.dod_zero += src.dod_zero;
    dst.dod_7b += src.dod_7b;
    dst.dod_9b += src.dod_9b;
    dst.dod_12b += src.dod_12b;
    dst.dod_32b += src.dod_32b;
    dst.dod_64b += src.dod_64b;
    dst.xor_raw_first += src.xor_raw_first;
    dst.xor_zero += src.xor_zero;
    dst.xor_reuse += src.xor_reuse;
    dst.xor_new += src.xor_new;
}

fn downsample(samples: &[Sample], step_ms: i64, agg: &str) -> Result<Vec<RangePoint>, String> {
    let mut buckets: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for s in samples {
        let bucket_ts = s.ts_ms.div_euclid(step_ms) * step_ms;
        buckets.entry(bucket_ts).or_default().push(s.value);
    }
    let mut out = Vec::with_capacity(buckets.len());
    for (ts_ms, vals) in buckets {
        let value = match agg {
            "avg" | "mean" => vals.iter().sum::<f64>() / vals.len() as f64,
            "sum" => vals.iter().sum::<f64>(),
            "min" => vals.iter().copied().fold(f64::INFINITY, f64::min),
            "max" => vals.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            "last" => *vals.last().unwrap_or(&0.0),
            "count" => vals.len() as f64,
            other => {
                return Err(format!(
                    "unsupported aggregation '{other}' (expected avg, sum, min, max, last, count)"
                ));
            }
        };
        out.push(RangePoint { ts_ms, value });
    }
    Ok(out)
}

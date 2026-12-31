//! Core thread-safe `WatchdogEngine` coordinating ingestion, validation,
//! marginal cardinality watchdog, deduplication, poison-clock-guarded
//! watermarks, sliding/tumbling windows with DDSketch & revisions,
//! Gorilla vs Chimp chunk racing, WAL + immutable segment persistence,
//! and conservation-of-samples accounting.

use crate::core::accounting::{Accounting, AccountingSnapshot, Outcome};
use crate::core::config::{Config, LatePolicy};
use crate::core::hash::{canonicalize_series, hash_bytes};
use crate::core::line::RawPoint;
use crate::gorilla::codec::{decode_chunk, inspect_chunk_xray, BitHistogram, ChunkXray, Sample};
use crate::gorilla::series_buffer::{SealedChunkRecord, SeriesBuffer};
use crate::storage::segment::{write_segment, SegmentManifest};
use crate::storage::wal::Wal;
use crate::watchdog::policy::{
    CardinalityWatchdog, GuardAction, WatchdogConfig, WatchdogReport, WatchdogRule,
};
use crate::watermark::dedup::DedupRing;
use crate::watermark::tracker::{ArrivalClass, WatermarkSnapshot, WatermarkTracker};
use crate::watermark::window::{
    LateEventInput, LateEventRecord, RevisionRecord, SampleWindowInput, WindowBucket, WindowEngine,
};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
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
    pub rolled_up: u64,
    pub deduped: u64,
    pub side_output: u64,
    pub late_dropped: u64,
    pub shed: u64,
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
    pub chimp_bytes: u64,
    pub raw_bytes: u64,
    pub delta_only_bytes: u64,
    pub unsorted_gorilla_bytes: u64,
    pub bytes_per_sample: f64,
    pub chimp_bytes_per_sample: f64,
    pub ratio_vs_raw: f64,
    pub ooo_penalty_ratio: f64,
    pub gorilla_wins: u64,
    pub chimp_wins: u64,
    pub codec_ties: u64,
    pub histogram: BitHistogram,
}

#[derive(Debug, Clone)]
pub struct StorageStats {
    pub persistence_enabled: bool,
    pub segments_written: u64,
    pub wal_recovered_records: usize,
    pub wal_corrupt_frames: u64,
    pub wal_truncated_tail_bytes: u64,
    pub recent_segments: Vec<SegmentManifest>,
}

#[derive(Debug, Clone)]
pub struct EngineStats {
    pub version: &'static str,
    pub uptime_secs: u64,
    pub active_series: usize,
    pub max_series: usize,
    pub active_windows: usize,
    pub side_output_buffered: usize,
    pub revisions_buffered: usize,
    pub late_policy: &'static str,
    pub accounting: AccountingSnapshot,
    pub compression: CompressionStats,
    pub watermarks: WatermarkSnapshot,
    pub storage: StorageStats,
    pub http_requests_total: u64,
    pub http_errors_total: u64,
}

struct EngineState {
    series: HashMap<u64, SeriesBuffer>,
    key_to_id: HashMap<String, u64>,
    sealed_chunks: VecDeque<SealedChunkRecord>,
    chunks_by_id: HashMap<u64, SealedChunkRecord>,
    pending_segment: Vec<SealedChunkRecord>,
    next_chunk_id: u64,
    next_segment_id: u64,
    segments: Vec<SegmentManifest>,
    wal: Option<Wal>,
    wal_recovered_records: usize,
    dedup: DedupRing,
    watermarks: WatermarkTracker,
    windows: WindowEngine,
    watchdog: CardinalityWatchdog,
    sealed_samples_total: u64,
    compressed_bytes_total: u64,
    chimp_bytes_total: u64,
    raw_bytes_total: u64,
    delta_only_bytes_total: u64,
    unsorted_gorilla_bytes_total: u64,
    gorilla_wins: u64,
    chimp_wins: u64,
    codec_ties: u64,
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
            config.poison_clock_threshold_ms,
            config.idle_source_after_ms,
        );
        let windows = WindowEngine::new(
            config.window_ms,
            config.slide_ms,
            config.grace_ms,
            config.max_series.saturating_mul(4).clamp(1_024, 64_000),
            config.side_output_cap,
        );
        let watchdog = CardinalityWatchdog::new(WatchdogConfig {
            metric_series_budget: config.metric_series_budget,
            tenant_series_budget: config.tenant_series_budget,
            max_memory_bytes: config.max_memory_bytes,
            auto_enforce_rollup: config.auto_enforce_rollup,
            ..WatchdogConfig::default()
        });

        let (wal, wal_recovered_records) = if let Some(ref dir) = config.data_dir {
            let wal_path = PathBuf::from(dir).join("wal").join("active.wal");
            match Wal::open_and_recover(&wal_path, config.wal_fsync) {
                Ok((w, recs, stats)) => {
                    if stats.corrupt_frames > 0 || stats.truncated_tail_bytes > 0 {
                        eprintln!(
                            "WAL recovery: recovered={} corrupt_frames={} truncated_tail={}B",
                            stats.recovered_records,
                            stats.corrupt_frames,
                            stats.truncated_tail_bytes
                        );
                    }
                    (Some(w), recs.len())
                }
                Err(e) => {
                    eprintln!("WAL open warning: {e}");
                    (None, 0)
                }
            }
        } else {
            (None, 0)
        };

        Arc::new(Self {
            config,
            started_at_ms: now_ms(),
            accounting: Accounting::default(),
            state: RwLock::new(EngineState {
                series: HashMap::new(),
                key_to_id: HashMap::new(),
                sealed_chunks: VecDeque::new(),
                chunks_by_id: HashMap::new(),
                pending_segment: Vec::new(),
                next_chunk_id: 1,
                next_segment_id: 1,
                segments: Vec::new(),
                wal,
                wal_recovered_records,
                dedup,
                watermarks,
                windows,
                watchdog,
                sealed_samples_total: 0,
                compressed_bytes_total: 0,
                chimp_bytes_total: 0,
                raw_bytes_total: 0,
                delta_only_bytes_total: 0,
                unsorted_gorilla_bytes_total: 0,
                gorilla_wins: 0,
                chimp_wins: 0,
                codec_ties: 0,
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
            let mut canon = match canonicalize_series(&pt.metric, &pt.labels) {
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
                .unwrap_or("default")
                .to_string();

            // Retry/duplicate suppression on original series identity before mutating state.
            if st.dedup.check_and_insert(canon.id, event_ts_ms) {
                res.deduped += 1;
                self.accounting.record(Outcome::Deduped);
                continue;
            }

            // Update rough memory estimate for the watchdog circuit breaker.
            let est_bytes = st.compressed_bytes_total as usize
                + st.series.len().saturating_mul(256)
                + st.sealed_chunks.len().saturating_mul(128);
            st.watchdog.update_memory_estimate(est_bytes);

            let already_active = st.series.contains_key(&canon.id);
            let action =
                st.watchdog
                    .evaluate(&canon.metric, canon.id, &canon.labels, already_active);

            let mut was_rolled_up = false;
            match action {
                GuardAction::Allow { .. } => {}
                GuardAction::Rollup { rolled_labels, .. } => {
                    if let Ok(rebuilt) = canonicalize_series(&canon.metric, &rolled_labels) {
                        canon = rebuilt;
                        was_rolled_up = true;
                    }
                }
                GuardAction::Shed { .. } => {
                    res.shed += 1;
                    self.accounting.record(Outcome::Shed);
                    continue;
                }
                GuardAction::Quarantine { .. } => {
                    res.quarantined += 1;
                    self.accounting.record(Outcome::Quarantined);
                    continue;
                }
            }

            // Global hard active-series ceiling as final defense.
            if !st.series.contains_key(&canon.id) && st.series.len() >= self.config.max_series {
                res.quarantined += 1;
                self.accounting.record(Outcome::Quarantined);
                continue;
            }

            let arrival = st.watermarks.observe(&partition, event_ts_ms, ingest_ts_ms);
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
                    LatePolicy::SideOutput | LatePolicy::RetractAndEmit => {
                        st.windows.record_side_output(LateEventInput {
                            series_key: canon.key,
                            partition,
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
                    let (is_late, lateness_ms, wm_at_arr) = match arrival {
                        ArrivalClass::LateWithinGrace {
                            lateness_ms,
                            watermark_ms,
                        } => (true, lateness_ms, watermark_ms),
                        _ => (
                            false,
                            0,
                            st.watermarks.global_watermark().unwrap_or(event_ts_ms),
                        ),
                    };

                    if is_late && self.config.late_policy == LatePolicy::DropAndCount {
                        res.late_dropped += 1;
                        self.accounting.record(Outcome::LateDropped);
                        continue;
                    }

                    // Persist valid sample to WAL before mutating memory if persistence enabled.
                    if let Some(ref mut wal) = st.wal {
                        let rec_line = format!("{} {} {}\n", canon.key, pt.value, event_ts_ms);
                        let _ = wal.append(1, rec_line.as_bytes());
                    }

                    let series_id = canon.id;
                    let series_key = canon.key.clone();
                    let metric = canon.metric.clone();

                    st.windows.add_sample(SampleWindowInput {
                        series_id,
                        series_key: &series_key,
                        ts_ms: event_ts_ms,
                        value: pt.value,
                        is_late,
                        partition: &partition,
                        lateness_ms,
                        watermark_at_arrival_ms: wm_at_arr,
                    });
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
                            if was_rolled_up {
                                res.rolled_up += 1;
                                self.accounting.record(Outcome::RolledUp);
                            } else {
                                res.accepted += 1;
                                self.accounting.record(Outcome::Accepted);
                            }
                        }
                        Ok(None) => {
                            if was_rolled_up {
                                res.rolled_up += 1;
                                self.accounting.record(Outcome::RolledUp);
                            } else {
                                res.accepted += 1;
                                self.accounting.record(Outcome::Accepted);
                            }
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
        if let Some(ref mut wal) = st.wal {
            let _ = wal.sync();
        }
        flushed
    }

    /// Seals pending hot-heads and writes an immutable segment directory if `data_dir` is set.
    pub fn flush_segment(&self) -> Result<Option<SegmentManifest>, String> {
        self.flush_all();
        let Some(ref data_dir) = self.config.data_dir else {
            return Ok(None);
        };
        let mut st = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if st.pending_segment.is_empty() {
            return Ok(None);
        }
        let seg_id = st.next_segment_id;
        st.next_segment_id += 1;
        let seg_root = PathBuf::from(data_dir).join("segments");
        let records = std::mem::take(&mut st.pending_segment);
        let (_, manifest) = write_segment(&seg_root, seg_id, &records)?;
        st.segments.push(manifest.clone());
        Ok(Some(manifest))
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
        st.chimp_bytes_total += chunk.chimp_bytes as u64;
        st.raw_bytes_total += chunk.raw_bytes as u64;
        st.delta_only_bytes_total += chunk.delta_only_bytes as u64;
        st.unsorted_gorilla_bytes_total += chunk.unsorted_gorilla_bytes as u64;
        match chunk.codec_winner() {
            "gorilla" => st.gorilla_wins += 1,
            "chimp" => st.chimp_wins += 1,
            _ => st.codec_ties += 1,
        }
        add_histogram(&mut st.histogram_total, &chunk.histogram);

        let rec = SealedChunkRecord {
            chunk_id,
            series_id,
            series_key,
            metric,
            chunk,
        };
        if self.config.data_dir.is_some() {
            st.pending_segment.push(rec.clone());
        }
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

    pub fn set_watchdog_rule(&self, rule: WatchdogRule) {
        self.state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .watchdog
            .set_rule(rule);
    }

    pub fn set_shadow_dry_run(&self, enabled: bool) {
        self.state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .watchdog
            .set_shadow_dry_run(enabled);
    }

    pub fn watchdog_report(&self) -> WatchdogReport {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .watchdog
            .report()
    }

    pub fn prometheus_relabel_yaml(&self) -> String {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .watchdog
            .export_prometheus_relabel_yaml()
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

    pub fn revisions(&self, limit: usize) -> Vec<RevisionRecord> {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .windows
            .recent_revisions(limit)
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
        let chimp_bytes_per_sample = if st.sealed_samples_total == 0 {
            0.0
        } else {
            st.chimp_bytes_total as f64 / st.sealed_samples_total as f64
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

        let (wal_corrupt, wal_trunc) = st
            .wal
            .as_ref()
            .map(|w| (w.corrupt_frames_seen, w.truncated_tail_bytes))
            .unwrap_or((0, 0));

        EngineStats {
            version: env!("CARGO_PKG_VERSION"),
            uptime_secs: now_ms().saturating_sub(self.started_at_ms).max(0) as u64 / 1_000,
            active_series: st.series.len(),
            max_series: self.config.max_series,
            active_windows: st.windows.active_window_count(),
            side_output_buffered: st.windows.side_output_len(),
            revisions_buffered: st.windows.revision_count(),
            late_policy: self.config.late_policy.as_str(),
            accounting: self.accounting.snapshot(),
            compression: CompressionStats {
                sealed_chunks: st.sealed_chunks.len(),
                sealed_samples: st.sealed_samples_total,
                compressed_bytes: st.compressed_bytes_total,
                chimp_bytes: st.chimp_bytes_total,
                raw_bytes: st.raw_bytes_total,
                delta_only_bytes: st.delta_only_bytes_total,
                unsorted_gorilla_bytes: st.unsorted_gorilla_bytes_total,
                bytes_per_sample,
                chimp_bytes_per_sample,
                ratio_vs_raw,
                ooo_penalty_ratio,
                gorilla_wins: st.gorilla_wins,
                chimp_wins: st.chimp_wins,
                codec_ties: st.codec_ties,
                histogram: st.histogram_total.clone(),
            },
            watermarks: st.watermarks.snapshot(),
            storage: StorageStats {
                persistence_enabled: self.config.data_dir.is_some(),
                segments_written: st.segments.len() as u64,
                wal_recovered_records: st.wal_recovered_records,
                wal_corrupt_frames: wal_corrupt,
                wal_truncated_tail_bytes: wal_trunc,
                recent_segments: st.segments.iter().rev().take(20).cloned().collect(),
            },
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_errors_total: self.http_errors_total.load(Ordering::Relaxed),
        }
    }

    pub fn render_prometheus_metrics(&self) -> String {
        let s = self.stats();
        let a = s.accounting;
        let c = s.compression;
        let w = s.watermarks;
        let wd = self.watchdog_report();
        let wm_ms = w.global_watermark_ms.unwrap_or(0);
        let mut out = String::with_capacity(4096);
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

        out.push_str(
            "# HELP watchdog_estimated_memory_bytes Estimated memory tracked by circuit breaker.\n",
        );
        out.push_str("# TYPE watchdog_estimated_memory_bytes gauge\n");
        out.push_str(&format!(
            "watchdog_estimated_memory_bytes {}\n",
            wd.estimated_memory_bytes
        ));
        out.push_str(&format!(
            "watchdog_memory_breaker_open {}\n",
            u8::from(wd.memory_breaker_open)
        ));

        out.push_str("# HELP watchdog_global_watermark_ms Global event-time watermark epoch ms.\n");
        out.push_str("# TYPE watchdog_global_watermark_ms gauge\n");
        out.push_str(&format!("watchdog_global_watermark_ms {wm_ms}\n"));
        out.push_str(&format!(
            "watchdog_poison_clock_quarantined {}\n",
            w.poison_quarantined_count
        ));
        out.push_str(&format!(
            "watchdog_idle_partitions_evicted {}\n",
            w.idle_evicted_count
        ));
        out.push_str(&format!(
            "watchdog_revisions_buffered {}\n",
            s.revisions_buffered
        ));

        out.push_str(
            "# HELP watchdog_gorilla_bytes_per_sample Average Gorilla bytes per sealed sample.\n",
        );
        out.push_str("# TYPE watchdog_gorilla_bytes_per_sample gauge\n");
        out.push_str(&format!(
            "watchdog_gorilla_bytes_per_sample {:.4}\n",
            c.bytes_per_sample
        ));
        out.push_str(&format!(
            "watchdog_chimp_bytes_per_sample {:.4}\n",
            c.chimp_bytes_per_sample
        ));
        out.push_str(&format!(
            "watchdog_gorilla_ratio_vs_raw {:.4}\n",
            c.ratio_vs_raw
        ));
        out.push_str(&format!(
            "watchdog_sealed_chunks_total {}\n",
            c.sealed_chunks
        ));

        out.push_str("# HELP watchdog_wal_corrupt_frames_total Corrupt WAL frames quarantined.\n");
        out.push_str("# TYPE watchdog_wal_corrupt_frames_total counter\n");
        out.push_str(&format!(
            "watchdog_wal_corrupt_frames_total {}\n",
            s.storage.wal_corrupt_frames
        ));
        out.push_str(&format!(
            "watchdog_wal_truncated_tail_bytes {}\n",
            s.storage.wal_truncated_tail_bytes
        ));
        out.push_str(&format!(
            "watchdog_segments_written_total {}\n",
            s.storage.segments_written
        ));

        out.push_str("# HELP watchdog_http_requests_total HTTP requests served.\n");
        out.push_str("# TYPE watchdog_http_requests_total counter\n");
        out.push_str(&format!(
            "watchdog_http_requests_total {}\n",
            s.http_requests_total
        ));
        out.push_str(&format!(
            "watchdog_http_errors_total {}\n",
            s.http_errors_total
        ));
        out
    }

    /// Generates one deterministic synthetic telemetry tick for live demo deployments.
    /// When `ts_override_ms` is passed, uses it to seed evenly spaced historical points.
    pub fn emit_demo_tick_at(&self, tick: u64, now: i64) {
        let mut batch = Vec::with_capacity(14);
        let partitions = ["us-west-1a", "us-east-1b", "eu-central-1a"];
        for (idx, part) in partitions.iter().enumerate() {
            let mut labels = BTreeMap::new();
            labels.insert("region".to_string(), (*part).to_string());
            labels.insert("service".to_string(), "checkout-api".to_string());
            labels.insert("tenant".to_string(), "acme".to_string());
            labels.insert("tier".to_string(), "critical".to_string());
            labels.insert("partition".to_string(), (*part).to_string());
            let phase = (tick as f64) * 0.37 + (idx as f64) * 1.1;
            // High-precision floating-point latency so Chimp wins chunks head-to-head.
            let latency =
                18.0 + phase.sin() * 4.5 + (phase * 0.7).cos() * std::f64::consts::FRAC_1_SQRT_2;
            let skew = if tick % 7 == 0 && idx == 1 {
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
            // Steady gauge illustrating Gorilla's 1-bit XOR=0 dominance.
            let cpu = if tick % 8 == 0 { 42.5 } else { 42.0 };
            batch.push(RawPoint {
                metric: "k8s.pod.cpu_pct".to_string(),
                labels,
                value: cpu,
                ts_ms: Some(now - idx as i64 * 50),
                partition: Some((*part).to_string()),
            });
        }
        // Late-within-grace arrival triggers revisioned `retract_and_emit` ledger entries.
        if tick > 30 && tick % 18 == 0 {
            let mut labels = BTreeMap::new();
            labels.insert("region".to_string(), "us-east-1b".to_string());
            labels.insert("service".to_string(), "checkout-api".to_string());
            labels.insert("tenant".to_string(), "acme".to_string());
            labels.insert("tier".to_string(), "critical".to_string());
            labels.insert("partition".to_string(), "us-east-1b".to_string());
            batch.push(RawPoint {
                metric: "http.server.latency_ms".to_string(),
                labels,
                value: 31.425,
                ts_ms: Some(now - self.config.allowed_lateness_ms - 1_500),
                partition: Some("us-east-1b".to_string()),
            });
        }
        if tick % 16 == 0 {
            let mut labels = BTreeMap::new();
            labels.insert("region".to_string(), "eu-central-1a".to_string());
            labels.insert("service".to_string(), "checkout-api".to_string());
            labels.insert("tenant".to_string(), "acme".to_string());
            labels.insert("partition".to_string(), "eu-central-1a".to_string());
            batch.push(RawPoint {
                metric: "http.server.latency_ms".to_string(),
                labels,
                value: 63.25,
                ts_ms: Some(now - self.config.allowed_lateness_ms - self.config.grace_ms - 4_000),
                partition: Some("eu-central-1a".to_string()),
            });
        }
        if tick % 14 == 0 {
            if let Some(first) = batch.first().cloned() {
                batch.push(first);
            }
        }
        self.ingest_batch(batch, now);
    }

    pub fn emit_demo_tick(&self, tick: u64) {
        self.emit_demo_tick_at(tick, now_ms());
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

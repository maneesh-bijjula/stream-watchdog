export interface AccountingSnapshot {
  ingested: number;
  accepted: number;
  rolled_up: number;
  side_output: number;
  late_dropped: number;
  shed: number;
  quarantined: number;
  deduped: number;
  invalid: number;
  drift: number;
}

export interface BitHistogram {
  dod_raw_first: number;
  dod_zero: number;
  dod_7b: number;
  dod_9b: number;
  dod_12b: number;
  dod_32b: number;
  dod_64b: number;
  xor_raw_first: number;
  xor_zero: number;
  xor_reuse: number;
  xor_new: number;
}

export interface EngineStats {
  version: string;
  uptime_secs: number;
  active_series: number;
  max_series: number;
  active_windows: number;
  side_output_buffered: number;
  revisions_buffered: number;
  late_policy: string;
  http_requests_total: number;
  http_errors_total: number;
  accounting: AccountingSnapshot;
  compression: {
    sealed_chunks: number;
    sealed_samples: number;
    compressed_bytes: number;
    chimp_bytes: number;
    raw_bytes: number;
    delta_only_bytes: number;
    unsorted_gorilla_bytes: number;
    bytes_per_sample: number;
    chimp_bytes_per_sample: number;
    ratio_vs_raw: number;
    ooo_penalty_ratio: number;
    gorilla_wins: number;
    chimp_wins: number;
    codec_ties: number;
    histogram: BitHistogram;
  };
}

export interface PartitionState {
  partition: string;
  health: "active" | "idle_evicted" | "poison_clock_quarantined";
  median_offset_ms: number;
  max_event_ts_ms: number;
  watermark_ms: number;
  last_ingest_ts_ms: number;
  samples: number;
  late_samples: number;
  future_rejected: number;
}

export interface RegretPoint {
  allowed_lateness_ms: number;
  completeness_pct: number;
  late_drop_pct: number;
}

export interface WatermarkSnapshot {
  global_watermark_ms: number | null;
  holdback_partition: string | null;
  allowed_lateness_ms: number;
  grace_ms: number;
  future_skew_ms: number;
  poison_clock_threshold_ms: number;
  idle_source_after_ms: number;
  cohort_median_offset_ms: number;
  poison_quarantined_count: number;
  idle_evicted_count: number;
  recommended_lateness_p95_ms: number;
  recommended_lateness_p99_ms: number;
  regret_curve: RegretPoint[];
  partitions: PartitionState[];
}

export interface WindowBucket {
  series_key: string;
  window_start_ms: number;
  window_end_ms: number;
  state: "open" | "fired" | "accumulating" | "sealed";
  revision: number;
  count: number;
  late_count: number;
  sum: number;
  mean: number;
  min: number;
  max: number;
  p50: number;
  p95: number;
  p99: number;
}

export interface RevisionRecord {
  seq: number;
  series_key: string;
  cause_partition: string;
  window_start_ms: number;
  window_end_ms: number;
  revision: number;
  prev_count: number;
  new_count: number;
  lateness_ms: number;
  watermark_at_arrival_ms: number;
  prev_sum: number;
  new_sum: number;
  delta_value: number;
}

export interface LateEventRecord {
  seq: number;
  series_key: string;
  partition: string;
  event_ts_ms: number;
  ingest_ts_ms: number;
  watermark_at_arrival_ms: number;
  lateness_ms: number;
  window_start_ms: number;
  reason: string;
  value: number;
}

export interface LabelAttribution {
  label_key: string;
  distinct_values_est: number;
  series_without_label_est: number;
  marginal_reduction_pct: number;
}

export interface MetricReport {
  metric: string;
  state: "normal" | "warn" | "rollup" | "shed" | "quarantine";
  active_series: number;
  budget: number;
  utilization_pct: number;
  full_series_hll_est: number;
  shadow_dry_run_active: boolean;
  shadow_projected_series: number;
  shadow_reduction_pct: number;
  auto_rollup_label: string | null;
  attributions: LabelAttribution[];
}

export interface TenantUsage {
  tenant: string;
  active_series: number;
  budget: number;
  shed_total: number;
  quarantined_total: number;
}

export interface WatchdogReport {
  estimated_memory_bytes: number;
  max_memory_bytes: number;
  memory_breaker_open: boolean;
  metrics: MetricReport[];
  tenants: TenantUsage[];
  top_offenders: { item: string; count: number; max_error: number }[];
  rules: {
    metric: string;
    mode: "shadow" | "enforce";
    drop_labels: string[];
    series_budget: number | null;
  }[];
}

export interface ChunkSummary {
  chunk_id: number;
  series_key: string;
  sample_count: number;
  min_ts: number;
  max_ts: number;
  compressed_bytes: number;
  chimp_bytes: number;
  codec_winner: "gorilla" | "chimp" | "tie";
  raw_bytes: number;
  delta_only_bytes: number;
  unsorted_gorilla_bytes: number;
  bytes_per_sample: number;
  ratio_vs_raw: number;
  crc32c: string;
}

export interface SampleXray {
  idx: number;
  ts_ms: number;
  value: number;
  dod_ms: number;
  dod_bucket: string;
  dod_bits: number;
  xor_hex: string;
  xor_bucket: string;
  xor_leading: number;
  xor_trailing: number;
  xor_meaningful_bits: number;
  xor_bits: number;
  total_bits: number;
}

export interface ChunkXray extends ChunkSummary {
  bit_len: number;
  round_trip_exact: boolean;
  max_ulp_diff: number;
  histogram: BitHistogram;
  samples: SampleXray[];
}

export interface SegmentStatus {
  persistence_enabled: boolean;
  segments_written: number;
  wal_recovered_records: number;
  wal_corrupt_frames: number;
  wal_truncated_tail_bytes: number;
  segments: {
    segment_id: number;
    chunk_count: number;
    min_ts: number;
    max_ts: number;
    chunks_crc32c: string;
    index_crc32c: string;
    dict_crc32c: string;
  }[];
}

export interface ReplayScenario {
  id: string;
  description: string;
}

export interface ReplayOutcome {
  policy: string;
  duration_ms: number;
  ingested: number;
  accepted: number;
  rolled_up: number;
  side_output: number;
  late_dropped: number;
  shed: number;
  quarantined: number;
  deduped: number;
  invalid: number;
  drift: number;
  active_series: number;
  poison_quarantined: number;
  idle_evicted: number;
  revisions_emitted: number;
  gorilla_bytes: number;
  chimp_bytes: number;
  codec_winner: "gorilla" | "chimp" | "tie";
  watermark_delta_from_now_ms: number;
}

export interface AbReplayResult {
  scenario: string;
  points_replayed: number;
  a: ReplayOutcome;
  b: ReplayOutcome;
}

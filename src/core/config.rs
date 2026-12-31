//! Engine runtime configuration parsed from environment variables.

use std::env;

/// Late-event disposition policy applied to late arrivals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LatePolicy {
    DropAndCount,
    SideOutput,
    RetractAndEmit,
}

impl LatePolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            LatePolicy::DropAndCount => "drop_and_count",
            LatePolicy::SideOutput => "side_output",
            LatePolicy::RetractAndEmit => "retract_and_emit",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "drop_and_count" | "drop" => Ok(LatePolicy::DropAndCount),
            "side_output" | "side" => Ok(LatePolicy::SideOutput),
            "retract_and_emit" | "retract" => Ok(LatePolicy::RetractAndEmit),
            other => Err(format!(
                "invalid late policy '{other}' (expected drop_and_count, side_output, or retract_and_emit)"
            )),
        }
    }
}

/// WAL fsync durability mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    Always,
    Interval,
    None,
}

impl FsyncPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            FsyncPolicy::Always => "always",
            FsyncPolicy::Interval => "interval",
            FsyncPolicy::None => "none",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "always" => Ok(FsyncPolicy::Always),
            "interval" => Ok(FsyncPolicy::Interval),
            "none" => Ok(FsyncPolicy::None),
            other => Err(format!(
                "invalid WAL fsync policy '{other}' (expected always, interval, or none)"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub http_addr: String,
    pub tcp_addr: Option<String>,
    pub data_dir: Option<String>,
    pub wal_fsync: FsyncPolicy,
    pub allowed_lateness_ms: i64,
    pub window_ms: i64,
    pub slide_ms: i64,
    pub grace_ms: i64,
    pub future_skew_ms: i64,
    pub poison_clock_threshold_ms: i64,
    pub idle_source_after_ms: i64,
    pub chunk_capacity: usize,
    pub ooo_buffer_cap: usize,
    pub side_output_cap: usize,
    pub dedup_cap: usize,
    pub max_series: usize,
    pub metric_series_budget: usize,
    pub tenant_series_budget: usize,
    pub max_memory_bytes: usize,
    pub auto_enforce_rollup: bool,
    pub max_chunks_retained: usize,
    pub max_body_bytes: usize,
    pub worker_threads: usize,
    pub late_policy: LatePolicy,
    pub static_dir: Option<String>,
    pub demo_mode: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            http_addr: "0.0.0.0:8080".to_string(),
            tcp_addr: None,
            data_dir: None,
            wal_fsync: FsyncPolicy::Interval,
            allowed_lateness_ms: 2_500,
            window_ms: 10_000,
            slide_ms: 10_000,
            grace_ms: 5_000,
            future_skew_ms: 60_000,
            poison_clock_threshold_ms: 20_000,
            idle_source_after_ms: 30_000,
            chunk_capacity: 256,
            ooo_buffer_cap: 64,
            side_output_cap: 512,
            dedup_cap: 65_536,
            max_series: 20_000,
            metric_series_budget: 5_000,
            tenant_series_budget: 8_000,
            max_memory_bytes: 128 * 1024 * 1024,
            auto_enforce_rollup: true,
            max_chunks_retained: 4_096,
            max_body_bytes: 4 * 1024 * 1024,
            worker_threads: 8,
            late_policy: LatePolicy::SideOutput,
            static_dir: None,
            demo_mode: false,
        }
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let mut cfg = Self::default();
        if let Ok(v) = env::var("WATCHDOG_HTTP_ADDR") {
            if !v.trim().is_empty() {
                cfg.http_addr = v.trim().to_string();
            }
        }
        if let Ok(port) = env::var("PORT") {
            if env::var("WATCHDOG_HTTP_ADDR").is_err() && !port.trim().is_empty() {
                cfg.http_addr = format!("0.0.0.0:{}", port.trim());
            }
        }
        if let Ok(v) = env::var("WATCHDOG_TCP_ADDR") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                cfg.tcp_addr = Some(trimmed.to_string());
            }
        }
        if let Ok(v) = env::var("WATCHDOG_DATA_DIR") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                cfg.data_dir = Some(trimmed.to_string());
            }
        }
        if let Ok(v) = env::var("WATCHDOG_WAL_FSYNC") {
            cfg.wal_fsync = FsyncPolicy::parse(&v)?;
        }
        parse_env_i64("WATCHDOG_ALLOWED_LATENESS_MS", &mut cfg.allowed_lateness_ms)?;
        parse_env_i64("WATCHDOG_WINDOW_MS", &mut cfg.window_ms)?;
        if env::var("WATCHDOG_SLIDE_MS").is_ok() {
            parse_env_i64("WATCHDOG_SLIDE_MS", &mut cfg.slide_ms)?;
        } else {
            cfg.slide_ms = cfg.window_ms;
        }
        parse_env_i64("WATCHDOG_GRACE_MS", &mut cfg.grace_ms)?;
        parse_env_i64("WATCHDOG_FUTURE_SKEW_MS", &mut cfg.future_skew_ms)?;
        parse_env_i64(
            "WATCHDOG_POISON_CLOCK_MS",
            &mut cfg.poison_clock_threshold_ms,
        )?;
        parse_env_i64("WATCHDOG_IDLE_SOURCE_MS", &mut cfg.idle_source_after_ms)?;
        parse_env_usize("WATCHDOG_CHUNK_CAPACITY", &mut cfg.chunk_capacity)?;
        parse_env_usize("WATCHDOG_OOO_BUFFER_CAP", &mut cfg.ooo_buffer_cap)?;
        parse_env_usize("WATCHDOG_SIDE_OUTPUT_CAP", &mut cfg.side_output_cap)?;
        parse_env_usize("WATCHDOG_DEDUP_CAP", &mut cfg.dedup_cap)?;
        parse_env_usize("WATCHDOG_MAX_SERIES", &mut cfg.max_series)?;
        parse_env_usize("WATCHDOG_METRIC_BUDGET", &mut cfg.metric_series_budget)?;
        parse_env_usize("WATCHDOG_TENANT_BUDGET", &mut cfg.tenant_series_budget)?;
        if let Ok(mb) = env::var("WATCHDOG_MAX_MEMORY_MB") {
            let parsed = mb
                .trim()
                .parse::<usize>()
                .map_err(|_| format!("invalid integer for WATCHDOG_MAX_MEMORY_MB: '{mb}'"))?;
            cfg.max_memory_bytes = parsed.saturating_mul(1024 * 1024);
        }
        parse_env_usize("WATCHDOG_MAX_CHUNKS_RETAINED", &mut cfg.max_chunks_retained)?;
        parse_env_usize("WATCHDOG_MAX_BODY_BYTES", &mut cfg.max_body_bytes)?;
        parse_env_usize("WATCHDOG_WORKER_THREADS", &mut cfg.worker_threads)?;
        if let Ok(v) = env::var("WATCHDOG_LATE_POLICY") {
            cfg.late_policy = LatePolicy::parse(&v)?;
        }
        if let Ok(v) = env::var("WATCHDOG_AUTO_ROLLUP") {
            cfg.auto_enforce_rollup =
                matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes");
        }
        if let Ok(v) = env::var("WATCHDOG_STATIC_DIR") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                cfg.static_dir = Some(trimmed.to_string());
            }
        }
        if let Ok(v) = env::var("WATCHDOG_DEMO_MODE") {
            cfg.demo_mode = matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes");
        }
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.allowed_lateness_ms < 0 {
            return Err("allowed_lateness_ms must be >= 0".to_string());
        }
        if self.window_ms <= 0 || self.slide_ms <= 0 || self.slide_ms > self.window_ms {
            return Err("require 0 < slide_ms <= window_ms".to_string());
        }
        if self.grace_ms < 0 {
            return Err("grace_ms must be >= 0".to_string());
        }
        if self.future_skew_ms <= 0 {
            return Err("future_skew_ms must be > 0".to_string());
        }
        if self.poison_clock_threshold_ms <= 0 {
            return Err("poison_clock_threshold_ms must be > 0".to_string());
        }
        if self.idle_source_after_ms <= 0 {
            return Err("idle_source_after_ms must be > 0".to_string());
        }
        if self.chunk_capacity < 4 {
            return Err("chunk_capacity must be >= 4".to_string());
        }
        if self.max_series == 0 || self.metric_series_budget == 0 || self.tenant_series_budget == 0
        {
            return Err("series budgets must be > 0".to_string());
        }
        if self.max_memory_bytes < 1024 * 1024 {
            return Err("max_memory_bytes must be >= 1 MiB".to_string());
        }
        if self.max_chunks_retained == 0 || self.worker_threads == 0 {
            return Err("max_chunks_retained and worker_threads must be > 0".to_string());
        }
        Ok(())
    }
}

fn parse_env_i64(key: &str, target: &mut i64) -> Result<(), String> {
    if let Ok(v) = env::var(key) {
        *target = v
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("invalid integer for {key}: '{v}'"))?;
    }
    Ok(())
}

fn parse_env_usize(key: &str, target: &mut usize) -> Result<(), String> {
    if let Ok(v) = env::var(key) {
        *target = v
            .trim()
            .parse::<usize>()
            .map_err(|_| format!("invalid unsigned integer for {key}: '{v}'"))?;
    }
    Ok(())
}

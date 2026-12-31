//! Engine runtime configuration parsed from environment variables.

use std::env;

/// Late-event disposition policy applied when a sample arrives past watermark + grace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LatePolicy {
    DropAndCount,
    SideOutput,
}

impl LatePolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            LatePolicy::DropAndCount => "drop_and_count",
            LatePolicy::SideOutput => "side_output",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "drop_and_count" | "drop" => Ok(LatePolicy::DropAndCount),
            "side_output" | "side" => Ok(LatePolicy::SideOutput),
            other => Err(format!(
                "invalid late policy '{other}' (expected drop_and_count or side_output)"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub http_addr: String,
    pub allowed_lateness_ms: i64,
    pub window_ms: i64,
    pub grace_ms: i64,
    pub future_skew_ms: i64,
    pub chunk_capacity: usize,
    pub ooo_buffer_cap: usize,
    pub side_output_cap: usize,
    pub dedup_cap: usize,
    pub max_series: usize,
    pub max_chunks_retained: usize,
    pub max_body_bytes: usize,
    pub worker_threads: usize,
    pub late_policy: LatePolicy,
    pub demo_mode: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            http_addr: "0.0.0.0:8080".to_string(),
            allowed_lateness_ms: 2_500,
            window_ms: 10_000,
            grace_ms: 5_000,
            future_skew_ms: 60_000,
            chunk_capacity: 256,
            ooo_buffer_cap: 64,
            side_output_cap: 512,
            dedup_cap: 65_536,
            max_series: 20_000,
            max_chunks_retained: 4_096,
            max_body_bytes: 4 * 1024 * 1024,
            worker_threads: 8,
            late_policy: LatePolicy::SideOutput,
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
        parse_env_i64("WATCHDOG_ALLOWED_LATENESS_MS", &mut cfg.allowed_lateness_ms)?;
        parse_env_i64("WATCHDOG_WINDOW_MS", &mut cfg.window_ms)?;
        parse_env_i64("WATCHDOG_GRACE_MS", &mut cfg.grace_ms)?;
        parse_env_i64("WATCHDOG_FUTURE_SKEW_MS", &mut cfg.future_skew_ms)?;
        parse_env_usize("WATCHDOG_CHUNK_CAPACITY", &mut cfg.chunk_capacity)?;
        parse_env_usize("WATCHDOG_OOO_BUFFER_CAP", &mut cfg.ooo_buffer_cap)?;
        parse_env_usize("WATCHDOG_SIDE_OUTPUT_CAP", &mut cfg.side_output_cap)?;
        parse_env_usize("WATCHDOG_DEDUP_CAP", &mut cfg.dedup_cap)?;
        parse_env_usize("WATCHDOG_MAX_SERIES", &mut cfg.max_series)?;
        parse_env_usize("WATCHDOG_MAX_CHUNKS_RETAINED", &mut cfg.max_chunks_retained)?;
        parse_env_usize("WATCHDOG_MAX_BODY_BYTES", &mut cfg.max_body_bytes)?;
        parse_env_usize("WATCHDOG_WORKER_THREADS", &mut cfg.worker_threads)?;
        if let Ok(v) = env::var("WATCHDOG_LATE_POLICY") {
            cfg.late_policy = LatePolicy::parse(&v)?;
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
        if self.window_ms <= 0 {
            return Err("window_ms must be > 0".to_string());
        }
        if self.grace_ms < 0 {
            return Err("grace_ms must be >= 0".to_string());
        }
        if self.future_skew_ms <= 0 {
            return Err("future_skew_ms must be > 0".to_string());
        }
        if self.chunk_capacity < 4 {
            return Err("chunk_capacity must be >= 4".to_string());
        }
        if self.max_series == 0 {
            return Err("max_series must be > 0".to_string());
        }
        if self.max_chunks_retained == 0 {
            return Err("max_chunks_retained must be > 0".to_string());
        }
        if self.worker_threads == 0 {
            return Err("worker_threads must be > 0".to_string());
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

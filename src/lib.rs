#![forbid(unsafe_code)]
//! `stream-watchdog`: zero-dependency streaming telemetry ingestion,
//! marginal cardinality watchdog, poison-clock-guarded event-time watermarks,
//! Gorilla vs Chimp time-series compression, WAL + immutable chunk segments,
//! deterministic Flight Recorder A/B replay, and conservation accounting.

pub mod api;
pub mod core;
pub mod engine;
pub mod gorilla;
pub mod ingest;
pub mod replay;
pub mod storage;
pub mod watchdog;
pub mod watermark;

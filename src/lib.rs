#![forbid(unsafe_code)]
//! `stream-watchdog`: zero-dependency streaming telemetry ingestion,
//! event-time watermark tracking, duplicate suppression, conservation
//! accounting, and Gorilla DoD/XOR time-series compression.

pub mod api;
pub mod core;
pub mod engine;
pub mod gorilla;
pub mod ingest;
pub mod watermark;

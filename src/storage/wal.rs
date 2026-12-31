//! Append-only framed write-ahead log (WAL) with CRC32C verification,
//! configurable fsync policy, torn-tail truncation, and mid-file bit-flip
//! frame quarantine.
//!
//! Frame layout (14-byte header + payload):
//! `[magic "WDWL" (4B) | version u8 (1B) | flags u8 (1B) | len u32 LE (4B) | crc32c u32 LE (4B) | payload]`

use crate::core::config::FsyncPolicy;
use crate::core::crc32c;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const WAL_MAGIC: &[u8; 4] = b"WDWL";
const WAL_VERSION: u8 = 1;
const HEADER_LEN: usize = 14;
const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct WalRecoveryStats {
    pub recovered_records: usize,
    pub truncated_tail_bytes: u64,
    pub corrupt_frames: usize,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub flags: u8,
    pub payload: Vec<u8>,
}

pub struct Wal {
    path: PathBuf,
    file: File,
    fsync: FsyncPolicy,
    unflushed_writes: u64,
    pub corrupt_frames_seen: u64,
    pub truncated_tail_bytes: u64,
}

impl Wal {
    /// Opens (or creates) `path`, replays valid frames, truncates any torn
    /// tail bytes, and isolates mid-file CRC mismatches cleanly.
    pub fn open_and_recover(
        path: impl AsRef<Path>,
        fsync: FsyncPolicy,
    ) -> Result<(Self, Vec<WalRecord>, WalRecoveryStats), String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create WAL dir {}: {e}", parent.display()))?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("open WAL {}: {e}", path.display()))?;

        let file_len = file.metadata().map_err(|e| format!("stat WAL: {e}"))?.len();

        let mut raw = Vec::with_capacity(file_len.min(64 * 1024 * 1024) as usize);
        file.seek(SeekFrom::Start(0))
            .map_err(|e| format!("seek WAL start: {e}"))?;
        file.read_to_end(&mut raw)
            .map_err(|e| format!("read WAL: {e}"))?;

        let mut records = Vec::new();
        let mut corrupt_frames = 0usize;
        let mut truncated_tail_bytes = 0u64;
        let mut offset = 0usize;

        while offset < raw.len() {
            if raw.len() - offset < HEADER_LEN {
                // Partial header at EOF -> torn tail.
                truncated_tail_bytes = (raw.len() - offset) as u64;
                break;
            }
            if &raw[offset..offset + 4] != WAL_MAGIC {
                // Check if remaining bytes are torn tail or mid-file corruption.
                if let Some(next_rel) = find_next_magic(&raw[offset + 1..]) {
                    corrupt_frames += 1;
                    offset += 1 + next_rel;
                    continue;
                } else {
                    truncated_tail_bytes = (raw.len() - offset) as u64;
                    break;
                }
            }
            let version = raw[offset + 4];
            let flags = raw[offset + 5];
            let len = u32::from_le_bytes([
                raw[offset + 6],
                raw[offset + 7],
                raw[offset + 8],
                raw[offset + 9],
            ]) as usize;
            let expected_crc = u32::from_le_bytes([
                raw[offset + 10],
                raw[offset + 11],
                raw[offset + 12],
                raw[offset + 13],
            ]);

            if version != WAL_VERSION || len > MAX_FRAME_LEN {
                if let Some(next_rel) = find_next_magic(&raw[offset + HEADER_LEN..]) {
                    corrupt_frames += 1;
                    offset += HEADER_LEN + next_rel;
                    continue;
                } else {
                    truncated_tail_bytes = (raw.len() - offset) as u64;
                    break;
                }
            }
            if offset + HEADER_LEN + len > raw.len() {
                // Incomplete payload at EOF -> torn tail.
                truncated_tail_bytes = (raw.len() - offset) as u64;
                break;
            }

            let payload = &raw[offset + HEADER_LEN..offset + HEADER_LEN + len];
            let actual_crc = crc32c::checksum(payload);
            if actual_crc != expected_crc {
                // Bit-flip detected: quarantine this frame and continue scanning siblings!
                corrupt_frames += 1;
                offset += HEADER_LEN + len;
                continue;
            }

            records.push(WalRecord {
                flags,
                payload: payload.to_vec(),
            });
            offset += HEADER_LEN + len;
        }

        if truncated_tail_bytes > 0 {
            let valid_len = raw.len() as u64 - truncated_tail_bytes;
            file.set_len(valid_len)
                .map_err(|e| format!("truncate torn WAL tail: {e}"))?;
            let _ = file.sync_all();
        }
        file.seek(SeekFrom::End(0))
            .map_err(|e| format!("seek WAL end: {e}"))?;

        let stats = WalRecoveryStats {
            recovered_records: records.len(),
            truncated_tail_bytes,
            corrupt_frames,
        };
        Ok((
            Self {
                path,
                file,
                fsync,
                unflushed_writes: 0,
                corrupt_frames_seen: corrupt_frames as u64,
                truncated_tail_bytes,
            },
            records,
            stats,
        ))
    }

    pub fn append(&mut self, flags: u8, payload: &[u8]) -> Result<(), String> {
        if payload.len() > MAX_FRAME_LEN {
            return Err("WAL payload exceeds max frame length".to_string());
        }
        let crc = crc32c::checksum(payload);
        let mut header = [0u8; HEADER_LEN];
        header[0..4].copy_from_slice(WAL_MAGIC);
        header[4] = WAL_VERSION;
        header[5] = flags;
        header[6..10].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        header[10..14].copy_from_slice(&crc.to_le_bytes());

        self.file
            .write_all(&header)
            .and_then(|_| self.file.write_all(payload))
            .map_err(|e| format!("WAL append failed: {e}"))?;

        self.unflushed_writes += 1;
        match self.fsync {
            FsyncPolicy::Always => {
                self.file
                    .sync_data()
                    .map_err(|e| format!("WAL sync_data failed: {e}"))?;
                self.unflushed_writes = 0;
            }
            FsyncPolicy::Interval if self.unflushed_writes >= 64 => {
                self.file
                    .sync_data()
                    .map_err(|e| format!("WAL interval sync failed: {e}"))?;
                self.unflushed_writes = 0;
            }
            _ => {}
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<(), String> {
        self.file
            .sync_all()
            .map_err(|e| format!("WAL sync_all failed: {e}"))?;
        self.unflushed_writes = 0;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn find_next_magic(slice: &[u8]) -> Option<usize> {
    slice.windows(4).position(|w| w == WAL_MAGIC)
}

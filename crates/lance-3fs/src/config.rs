// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `ThreeFsConfig`: storage options parsing, validation and `/dev/shm` soft budget check.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::ThreeFsError;
use crate::iov_pool::MIN_ARENA_BYTES;

pub const MAX_IOV_BYTES: usize = 1 << 30;

const DEFAULT_SHARDS: usize = 4;
const DEFAULT_IOV_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_IOR_ENTRIES: u32 = 2048;
const DEFAULT_MAX_IOP_SIZE: u64 = 64 * 1024 * 1024;
const DEFAULT_MAX_BATCHED_RANGES: usize = 64;
const DEFAULT_MAX_BATCHED_READ_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_MIN_USRBIO_FILE_SIZE: u64 = 16 * 1024;
const DEFAULT_REAPER_POLL_MS: u64 = 500;
const DEFAULT_IO_HANG_WARN_MS: u64 = 30_000;
const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 5_000;

static SHM_WARNED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone)]
pub struct ThreeFsConfig {
    /// Number of shards; default 4.
    pub shards: usize,
    /// Per-shard Hf3fsIov capacity in bytes; default 64 MiB.
    pub iov_bytes: usize,
    /// Per-shard Hf3fsIor ring entries; default 2048.
    pub ior_entries: u32,
    /// PR-1 max single IO size; default 64 MiB.
    pub max_iop_size: u64,
    /// PR-2 max merged ranges per batch; default 64.
    pub max_batched_ranges: usize,
    /// PR-2 max bytes per batch; default 16 MiB.
    pub max_batched_read_bytes: u64,
    /// Scheduler coalescing block size; default 0.
    pub coalesce_block_size: usize,
    /// Files smaller than this fall back to FUSE in M3; default 16 KiB.
    pub min_usrbio_file_size: u64,
    /// Max cached registered files (2 fds each); default
    /// `min(1024, max(8, soft_rlimit_nofile / 4))`.
    pub max_cached_fds: usize,
    /// NUMA node; default -1.
    pub numa_node: i32,
    /// Reaper wait timeout in ms; default 500.
    pub reaper_poll_ms: u64,
    /// In-flight hang warning threshold in ms; default 30s.
    pub io_hang_warn_ms: u64,
    /// Shard shutdown drain timeout in ms; default 5s.
    pub shutdown_drain_timeout_ms: u64,
    /// Enable compact-extent zero-copy; default true.
    pub zero_copy: bool,
    /// Allow pread fallback on shm exhaustion/init failure; default true.
    pub fallback_pread_on_shm_exhausted: bool,
    /// Optional explicit libhf3fs_api_shared.so path (used in M3).
    pub lib_path: Option<PathBuf>,
    /// Scheduler/IO parallelism passed to BackendConfig; default 64.
    pub io_parallelism: usize,
    /// Prefer Lance lite scheduler; default false.
    pub prefers_lite_scheduler: bool,
    /// Allow fallback to local FUSE reader when path is not on 3FS; default false.
    pub fallback_non_3fs: bool,
    /// Request strict-batch IOR submission on vnext libraries; default false.
    pub strict_batch: bool,
}

fn soft_nofile_limit() -> u64 {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes into the caller-provided struct.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) };
    if rc == 0 { rl.rlim_cur } else { 1024 }
}

fn default_max_cached_fds() -> usize {
    let soft = soft_nofile_limit();
    (soft / 4).clamp(8, 1024) as usize
}

impl Default for ThreeFsConfig {
    fn default() -> Self {
        Self {
            shards: DEFAULT_SHARDS,
            iov_bytes: DEFAULT_IOV_BYTES,
            ior_entries: DEFAULT_IOR_ENTRIES,
            max_iop_size: DEFAULT_MAX_IOP_SIZE,
            max_batched_ranges: DEFAULT_MAX_BATCHED_RANGES,
            max_batched_read_bytes: DEFAULT_MAX_BATCHED_READ_BYTES,
            coalesce_block_size: 0,
            min_usrbio_file_size: DEFAULT_MIN_USRBIO_FILE_SIZE,
            max_cached_fds: default_max_cached_fds(),
            numa_node: -1,
            reaper_poll_ms: DEFAULT_REAPER_POLL_MS,
            io_hang_warn_ms: DEFAULT_IO_HANG_WARN_MS,
            shutdown_drain_timeout_ms: DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
            zero_copy: true,
            fallback_pread_on_shm_exhausted: true,
            lib_path: None,
            io_parallelism: 64,
            prefers_lite_scheduler: false,
            fallback_non_3fs: false,
            strict_batch: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShmBudgetCheck {
    Unknown {
        message: String,
    },
    Sufficient,
    Warn {
        required_bytes: u64,
        avail_bytes: u64,
    },
    Insufficient {
        required_bytes: u64,
        avail_bytes: u64,
    },
}

pub fn classify_shm_budget(shards: usize, iov_bytes: usize, avail_bytes: u64) -> ShmBudgetCheck {
    let required_bytes = (shards as u64).saturating_mul(iov_bytes as u64);
    if iov_bytes as u64 > avail_bytes {
        return ShmBudgetCheck::Insufficient {
            required_bytes,
            avail_bytes,
        };
    }
    if required_bytes.saturating_mul(2) > avail_bytes {
        return ShmBudgetCheck::Warn {
            required_bytes,
            avail_bytes,
        };
    }
    ShmBudgetCheck::Sufficient
}

impl ThreeFsConfig {
    pub fn validate(&self) -> Result<(), ThreeFsError> {
        let fail =
            |key: &'static str, reason: String| Err(ThreeFsError::InvalidConfig { key, reason });
        if self.shards < 1 || self.shards > 128 {
            return fail("threefs_shards", "must be in 1..=128".into());
        }
        if self.iov_bytes < MIN_ARENA_BYTES
            || self.iov_bytes > MAX_IOV_BYTES
            || !self.iov_bytes.is_multiple_of(4096)
        {
            return fail(
                "threefs_iov_bytes",
                format!("must be multiple of 4096 within {MIN_ARENA_BYTES}..={MAX_IOV_BYTES}"),
            );
        }
        if self.shards.checked_mul(self.iov_bytes).is_none() {
            return fail(
                "threefs_shards",
                "shards * iov_bytes overflows usize".into(),
            );
        }
        if self.ior_entries < 16 || self.ior_entries > i32::MAX as u32 {
            return fail("threefs_ior_entries", "must be in 16..=i32::MAX".into());
        }
        if self.max_batched_ranges < 1 {
            return fail("threefs_max_batched_ranges", "must be >= 1".into());
        }
        let Ok(batched) = u32::try_from(self.max_batched_ranges) else {
            return fail("threefs_max_batched_ranges", "exceeds u32".into());
        };
        if batched > self.ior_entries {
            return fail(
                "threefs_max_batched_ranges",
                "must be <= threefs_ior_entries".into(),
            );
        }
        if self.max_iop_size == 0 {
            return fail("threefs_max_iop_size", "must be > 0".into());
        }
        if self.max_batched_read_bytes == 0 {
            return fail("threefs_max_batched_read_bytes", "must be > 0".into());
        }
        if self.max_cached_fds < 8 {
            return fail("threefs_max_cached_fds", "must be >= 8".into());
        }
        if self.reaper_poll_ms < 1 || self.reaper_poll_ms > 5_000 {
            return fail("threefs_reaper_poll_ms", "must be in 1..=5000".into());
        }
        if self.io_parallelism < 1 || self.io_parallelism > 4096 {
            return fail("threefs_io_parallelism", "must be in 1..=4096".into());
        }
        if self.io_hang_warn_ms < 1 {
            return fail("threefs_io_timeout", "must be >= 1 ms".into());
        }
        if self.shutdown_drain_timeout_ms < 1 {
            return fail("threefs_shutdown_drain_timeout_ms", "must be >= 1".into());
        }
        if let Some(path) = &self.lib_path
            && path.as_os_str().is_empty()
        {
            return fail("threefs_lib_path", "must not be empty".into());
        }
        Ok(())
    }

    pub fn from_storage_options(opts: &HashMap<String, String>) -> Result<Self, ThreeFsError> {
        let mut cfg = Self::default();
        for (key, value) in opts {
            let invalid = |reason: String| ThreeFsError::InvalidConfig {
                key: leak_key(key),
                reason,
            };
            match key.as_str() {
                "threefs_shards" => {
                    cfg.shards = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_iov_bytes" => {
                    cfg.iov_bytes = parse_bytes(value).map_err(invalid)? as usize;
                }
                "threefs_ior_entries" => {
                    cfg.ior_entries = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_max_iop_size" => {
                    cfg.max_iop_size = parse_bytes(value).map_err(invalid)?;
                }
                "threefs_max_batched_ranges" => {
                    cfg.max_batched_ranges = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_max_batched_read_bytes" => {
                    cfg.max_batched_read_bytes = parse_bytes(value).map_err(invalid)?;
                }
                "threefs_coalesce_block_size" => {
                    cfg.coalesce_block_size = parse_bytes(value).map_err(invalid)? as usize;
                }
                "threefs_min_usrbio_file_size" => {
                    cfg.min_usrbio_file_size = parse_bytes(value).map_err(invalid)?;
                }
                "threefs_max_cached_fds" => {
                    cfg.max_cached_fds = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_numa_node" => {
                    cfg.numa_node = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_reaper_poll_ms" => {
                    cfg.reaper_poll_ms = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_io_timeout" => {
                    cfg.io_hang_warn_ms = parse_timeout_ms(value).map_err(invalid)?;
                }
                "threefs_shutdown_drain_timeout_ms" => {
                    cfg.shutdown_drain_timeout_ms = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_zero_copy" => {
                    cfg.zero_copy = parse_bool(value).map_err(invalid)?;
                }
                "threefs_fallback_pread_on_shm_exhausted" => {
                    cfg.fallback_pread_on_shm_exhausted = parse_bool(value).map_err(invalid)?;
                }
                "threefs_lib_path" => {
                    cfg.lib_path = Some(PathBuf::from(value));
                }
                "threefs_io_parallelism" => {
                    cfg.io_parallelism = value
                        .parse()
                        .map_err(|e: std::num::ParseIntError| invalid(e.to_string()))?;
                }
                "threefs_prefers_lite_scheduler" => {
                    cfg.prefers_lite_scheduler = parse_bool(value).map_err(invalid)?;
                }
                "threefs_fallback_non_3fs" => {
                    cfg.fallback_non_3fs = parse_bool(value).map_err(invalid)?;
                }
                "threefs_strict_batch" => {
                    cfg.strict_batch = parse_bool(value).map_err(invalid)?;
                }
                "threefs_transient_max_chunk" => {
                    return Err(ThreeFsError::InvalidConfig {
                        key: "threefs_transient_max_chunk",
                        reason: "not configurable: M1 v3 fixes min(8 MiB, transient_bytes / 2)"
                            .into(),
                    });
                }
                k if k.starts_with("threefs_") => {
                    // Unknown threefs_* keys are ignored for forward compatibility.
                }
                _ => {}
            }
        }
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn check_dev_shm_soft_budget(&self) -> ShmBudgetCheck {
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: c"/dev/shm" is a valid NUL-terminated string and statvfs
        // writes into `st`.
        let rc = unsafe { libc::statvfs(c"/dev/shm".as_ptr(), &mut st) };
        if rc != 0 {
            return ShmBudgetCheck::Unknown {
                message: std::io::Error::last_os_error().to_string(),
            };
        }
        let avail = (st.f_bavail as u64).saturating_mul(st.f_frsize as u64);
        classify_shm_budget(self.shards, self.iov_bytes, avail)
    }
}

fn leak_key(key: &str) -> &'static str {
    // Only used for config parse errors; keep a static key for known options
    // and fall back to a generic static label for unknown input.
    match key {
        "threefs_shards" => "threefs_shards",
        "threefs_iov_bytes" => "threefs_iov_bytes",
        "threefs_ior_entries" => "threefs_ior_entries",
        "threefs_max_iop_size" => "threefs_max_iop_size",
        "threefs_max_batched_ranges" => "threefs_max_batched_ranges",
        "threefs_max_batched_read_bytes" => "threefs_max_batched_read_bytes",
        "threefs_coalesce_block_size" => "threefs_coalesce_block_size",
        "threefs_min_usrbio_file_size" => "threefs_min_usrbio_file_size",
        "threefs_max_cached_fds" => "threefs_max_cached_fds",
        "threefs_numa_node" => "threefs_numa_node",
        "threefs_reaper_poll_ms" => "threefs_reaper_poll_ms",
        "threefs_io_timeout" => "threefs_io_timeout",
        "threefs_shutdown_drain_timeout_ms" => "threefs_shutdown_drain_timeout_ms",
        "threefs_zero_copy" => "threefs_zero_copy",
        "threefs_fallback_pread_on_shm_exhausted" => "threefs_fallback_pread_on_shm_exhausted",
        "threefs_lib_path" => "threefs_lib_path",
        "threefs_io_parallelism" => "threefs_io_parallelism",
        "threefs_prefers_lite_scheduler" => "threefs_prefers_lite_scheduler",
        "threefs_fallback_non_3fs" => "threefs_fallback_non_3fs",
        "threefs_strict_batch" => "threefs_strict_batch",
        _ => "threefs_options",
    }
}

fn parse_bytes(value: &str) -> Result<u64, String> {
    let s = value.trim();
    let lower = s.to_ascii_lowercase();
    let (num_len, mult) = if lower.ends_with("gib") {
        (s.len() - 3, 1u64 << 30)
    } else if lower.ends_with("mib") {
        (s.len() - 3, 1u64 << 20)
    } else if lower.ends_with("kib") {
        (s.len() - 3, 1u64 << 10)
    } else if lower.ends_with("gb") {
        (s.len() - 2, 1_000_000_000)
    } else if lower.ends_with("mb") {
        (s.len() - 2, 1_000_000)
    } else if lower.ends_with("kb") {
        (s.len() - 2, 1_000)
    } else if lower.ends_with('b') {
        (s.len() - 1, 1)
    } else {
        (s.len(), 1)
    };
    let n: u64 = s[..num_len]
        .trim()
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    n.checked_mul(mult)
        .ok_or_else(|| "byte size overflow".into())
}

fn parse_timeout_ms(value: &str) -> Result<u64, String> {
    let s = value.trim();
    if let Some(v) = s.strip_suffix("ms") {
        v.trim()
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())
    } else if let Some(v) = s.strip_suffix('s') {
        let secs: u64 = v
            .trim()
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        secs.checked_mul(1000)
            .ok_or_else(|| "timeout overflow".into())
    } else {
        let secs: u64 = s
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        secs.checked_mul(1000)
            .ok_or_else(|| "timeout overflow".into())
    }
}

fn parse_bool(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(format!("expected boolean, got `{other}`")),
    }
}

/// Emit the one-time /dev/shm warning (used by pool construction).
pub(crate) fn warn_shm_once(check: &ShmBudgetCheck) {
    let msg = match check {
        ShmBudgetCheck::Unknown { message } => {
            format!("/dev/shm statvfs unavailable ({message}); proceeding with lazy shard creation")
        }
        ShmBudgetCheck::Warn {
            required_bytes,
            avail_bytes,
        } => format!(
            "/dev/shm available {avail_bytes} bytes is less than 2x required {required_bytes} bytes; \
             multiple workers may exhaust /dev/shm"
        ),
        ShmBudgetCheck::Insufficient {
            required_bytes,
            avail_bytes,
        } => format!(
            "/dev/shm available {avail_bytes} bytes cannot fit a single iov ({required_bytes} bytes total configured)"
        ),
        ShmBudgetCheck::Sufficient => return,
    };
    if !SHM_WARNED.swap(true, Ordering::SeqCst) {
        log::warn!("lance-3fs: {msg}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_parsing() {
        let d = ThreeFsConfig::default();
        assert_eq!(d.shards, 4);
        assert_eq!(d.iov_bytes, 64 * 1024 * 1024);
        assert_eq!(d.ior_entries, 2048);
        assert_eq!(d.reaper_poll_ms, 500);
        assert_eq!(d.io_hang_warn_ms, 30_000);
        assert_eq!(d.shutdown_drain_timeout_ms, 5_000);
        assert!(d.max_cached_fds >= 8 && d.max_cached_fds <= 1024);
        d.validate().unwrap();

        let opts: HashMap<String, String> = [
            ("threefs_shards", "2"),
            ("threefs_iov_bytes", "80MiB"),
            ("threefs_ior_entries", "4096"),
            ("threefs_max_batched_ranges", "128"),
            ("threefs_io_timeout", "15"),
            ("threefs_zero_copy", "false"),
            ("threefs_fallback_pread_on_shm_exhausted", "false"),
            ("threefs_io_parallelism", "32"),
            ("threefs_prefers_lite_scheduler", "true"),
            ("threefs_fallback_non_3fs", "true"),
            ("threefs_strict_batch", "true"),
            ("threefs_unknown_future", "ignored"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let cfg = ThreeFsConfig::from_storage_options(&opts).unwrap();
        assert_eq!(cfg.shards, 2);
        assert_eq!(cfg.iov_bytes, 80 * 1024 * 1024);
        assert_eq!(cfg.ior_entries, 4096);
        assert_eq!(cfg.max_batched_ranges, 128);
        assert_eq!(cfg.io_hang_warn_ms, 15_000);
        assert!(!cfg.zero_copy);
        assert!(!cfg.fallback_pread_on_shm_exhausted);
        assert_eq!(cfg.io_parallelism, 32);
        assert!(cfg.prefers_lite_scheduler);
        assert!(cfg.fallback_non_3fs);
        assert!(cfg.strict_batch);
        assert!(!ThreeFsConfig::default().strict_batch);
    }

    #[test]
    fn parse_bytes_case_insensitive_units() {
        assert_eq!(parse_bytes("64MiB").unwrap(), 64 << 20);
        assert_eq!(parse_bytes("64mib").unwrap(), 64 << 20);
        assert_eq!(parse_bytes("64MIB").unwrap(), 64 << 20);
        assert_eq!(parse_bytes("2GiB").unwrap(), 2 << 30);
        assert_eq!(parse_bytes("2gib").unwrap(), 2 << 30);
        assert_eq!(parse_bytes("16KiB").unwrap(), 16 << 10);
        assert_eq!(parse_bytes("16kib").unwrap(), 16 << 10);
        assert_eq!(parse_bytes("1GB").unwrap(), 1_000_000_000);
        assert_eq!(parse_bytes("1gb").unwrap(), 1_000_000_000);
        assert_eq!(parse_bytes("1MB").unwrap(), 1_000_000);
        assert_eq!(parse_bytes("1mb").unwrap(), 1_000_000);
        assert_eq!(parse_bytes("1KB").unwrap(), 1_000);
        assert_eq!(parse_bytes("1kb").unwrap(), 1_000);
        assert_eq!(parse_bytes("512B").unwrap(), 512);
        assert_eq!(parse_bytes("512b").unwrap(), 512);
        assert_eq!(parse_bytes("512").unwrap(), 512);
        assert!(parse_bytes("12XB").is_err());
    }

    #[test]
    fn invalid_configs_rejected() {
        let cases: Vec<(&str, &str)> = vec![
            ("threefs_shards", "0"),
            ("threefs_shards", "129"),
            ("threefs_iov_bytes", "4MiB"),
            ("threefs_iov_bytes", "8388609"),
            ("threefs_iov_bytes", "2GiB"),
            ("threefs_ior_entries", "15"),
            ("threefs_max_batched_ranges", "0"),
            ("threefs_max_batched_ranges", "3000"),
            ("threefs_max_cached_fds", "7"),
            ("threefs_reaper_poll_ms", "0"),
            ("threefs_reaper_poll_ms", "5001"),
            ("threefs_io_parallelism", "0"),
            ("threefs_io_parallelism", "4097"),
            ("threefs_max_iop_size", "0"),
            ("threefs_transient_max_chunk", "8MiB"),
            ("threefs_zero_copy", "maybe"),
        ];
        for (k, v) in cases {
            let opts = HashMap::from([(k.to_string(), v.to_string())]);
            let err = ThreeFsConfig::from_storage_options(&opts).expect_err(k);
            assert!(
                matches!(err, ThreeFsError::InvalidConfig { .. }),
                "{k}: {err}"
            );
        }
    }

    #[test]
    fn shm_budget_classification() {
        assert_eq!(
            classify_shm_budget(4, 64 << 20, 1 << 30),
            ShmBudgetCheck::Sufficient
        );
        assert!(matches!(
            classify_shm_budget(4, 64 << 20, 300 << 20),
            ShmBudgetCheck::Warn { .. }
        ));
        assert!(matches!(
            classify_shm_budget(4, 64 << 20, 32 << 20),
            ShmBudgetCheck::Insufficient { .. }
        ));
        // Overflow-safe
        let _ = classify_shm_budget(usize::MAX, usize::MAX, 1);
    }
}

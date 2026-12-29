// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![allow(clippy::single_range_in_vec_init, clippy::field_reassign_with_default)]

//! T10: `harness = false` fork safety integration test for the reactor pool.
//! Verifies: (a) child sync owner check returns ForkViolation; (b) child
//! `drop(pool)` skips reaper wait / ior_destroy / iov_destroy / dereg_fd and
//! exits promptly; (c) parent remains fully usable and cleans up afterwards.

use std::ffi::CString;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hf3fs_usrbio_sys::{
    CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio, UsrBioSys,
};
use lance_3fs::{ThreeFsConfig, ThreeFsError, UsrBioReactorPool};
use tempfile::NamedTempFile;

fn pattern_byte(offset: u64) -> u8 {
    ((offset.wrapping_mul(131) ^ (offset >> 7)) & 0xFF) as u8
}

fn pattern_file(len: usize) -> NamedTempFile {
    let mut f = NamedTempFile::new().unwrap();
    let mut pos = 0usize;
    while pos < len {
        let n = (len - pos).min(4096);
        let buf: Vec<u8> = (0..n).map(|i| pattern_byte((pos + i) as u64)).collect();
        f.write_all(&buf).unwrap();
        pos += n;
    }
    f.flush().unwrap();
    f
}

fn main() {
    let faults = Arc::new(MockFaultConfig::new());
    let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
    let counters: CountersHandle = raw.counters();
    let norm = Arc::new(NormalizedUsrBio::new(raw));
    let sys: Arc<dyn UsrBioSys> = norm.clone();

    let mut cfg = ThreeFsConfig::default();
    cfg.shards = 1;
    cfg.iov_bytes = 8 * 1024 * 1024;
    cfg.ior_entries = 64;
    cfg.max_batched_ranges = 64;
    cfg.reaper_poll_ms = 25;
    cfg.max_cached_fds = 16;
    cfg.shutdown_drain_timeout_ms = 1000;

    let pool = UsrBioReactorPool::new(cfg, sys, CString::new("/mock/3fs").unwrap()).unwrap();

    let file = pattern_file(64 * 1024);
    let path = file.path().to_path_buf();

    // Warm-up read using a temporary (single-threaded) runtime.
    {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let out = rt
            .block_on(pool.read_ranges(&path, None, &[0..4096]))
            .unwrap();
        for (i, &b) in out[0].iter().enumerate() {
            assert_eq!(b, pattern_byte(i as u64));
        }
        drop(out);
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(counters.live_iovs(), 1);
    assert_eq!(counters.live_iors(), 1);
    assert_eq!(counters.live_reg_fds(), 1);

    // SAFETY: fork called with the local runtime already destroyed; the only
    // other thread is the reaper blocked in wait_for_ios. The child only runs
    // the sync owner check and drop before _exit.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        let start = Instant::now();
        match pool.check_owner_process() {
            Err(ThreeFsError::ForkViolation {
                owner_pid,
                current_pid,
            }) => {
                if owner_pid == current_pid {
                    unsafe { libc::_exit(11) };
                }
                let msg = ThreeFsError::ForkViolation {
                    owner_pid,
                    current_pid,
                }
                .to_string();
                if !msg.contains("multiprocessing_context='spawn'") {
                    unsafe { libc::_exit(12) };
                }
            }
            _ => unsafe { libc::_exit(13) },
        }
        drop(pool);
        if start.elapsed() > Duration::from_millis(500) {
            unsafe { libc::_exit(14) };
        }
        // Keep norm/counters alive in child; _exit skips all destructors.
        unsafe { libc::_exit(0) };
    }

    let mut status: libc::c_int = 0;
    let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
    assert_eq!(waited, pid, "waitpid failed");
    assert!(libc::WIFEXITED(status), "child did not exit normally");
    let code = libc::WEXITSTATUS(status);
    if code != 0 {
        eprintln!("fork_reactor_safety: child failed with exit code {code}");
        std::process::exit(1);
    }

    // Child drop must not touch 3FS C state.
    assert_eq!(counters.ior_destroy_calls(), 0);
    assert_eq!(counters.iov_destroy_calls(), 0);
    assert_eq!(counters.dereg_fd_calls(), 0);

    // Parent continues using the original pool.
    {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let ranges: Vec<std::ops::Range<u64>> =
            (0..32u64).map(|i| i * 512..(i + 1) * 512).collect();
        let out = rt.block_on(pool.read_ranges(&path, None, &ranges)).unwrap();
        assert_eq!(out.len(), 32);
        for (b, r) in out.iter().zip(ranges.iter()) {
            assert_eq!(b.len(), 512);
            for (j, &byte) in b.iter().enumerate() {
                assert_eq!(byte, pattern_byte(r.start + j as u64));
            }
        }
        drop(out);
    }

    drop(pool);
    assert_eq!(counters.ior_destroy_calls(), 1);
    assert_eq!(counters.iov_destroy_calls(), 1);
    assert_eq!(counters.dereg_fd_calls(), 1);
    assert_eq!(counters.live_iors(), 0);
    assert_eq!(counters.live_iovs(), 0);
    assert_eq!(counters.live_reg_fds(), 0);
    assert_eq!(norm.raw().destroy_with_inflight_errors(), 0);
    drop(norm);
    drop(file);
}

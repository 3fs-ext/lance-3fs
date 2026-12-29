// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![allow(clippy::single_range_in_vec_init, clippy::field_reassign_with_default)]

//! T8.3: idle Reaper CPU usage, in its own integration-test process so
//! `RUSAGE_SELF` is not polluted by other tests running in parallel.

use std::ffi::CString;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use hf3fs_usrbio_sys::{
    CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio, UsrBioSys,
};
use lance_3fs::{ThreeFsConfig, UsrBioReactorPool};
use tempfile::NamedTempFile;

fn cpu_time_ms() -> f64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage writes into the caller-provided struct.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    assert_eq!(rc, 0, "getrusage failed");
    let user = ru.ru_utime.tv_sec as f64 * 1000.0 + ru.ru_utime.tv_usec as f64 / 1000.0;
    let sys = ru.ru_stime.tv_sec as f64 * 1000.0 + ru.ru_stime.tv_usec as f64 / 1000.0;
    user + sys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_reaper_cpu_is_near_zero() {
    let faults = Arc::new(MockFaultConfig::new());
    let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
    let counters: CountersHandle = raw.counters();
    let norm = Arc::new(NormalizedUsrBio::new(raw));
    let sys: Arc<dyn UsrBioSys> = norm.clone();

    // T12/idle test intentionally uses the default reaper poll (500 ms).
    let mut cfg = ThreeFsConfig::default();
    cfg.shards = 4;
    cfg.iov_bytes = 8 * 1024 * 1024;
    cfg.ior_entries = 16;
    cfg.max_batched_ranges = 16;
    cfg.max_cached_fds = 16;

    let pool = UsrBioReactorPool::new(cfg, sys, CString::new("/mock/3fs").unwrap()).unwrap();

    let mut f = NamedTempFile::new().unwrap();
    let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
    f.write_all(&data).unwrap();
    f.flush().unwrap();

    // Round-robin 4 reads to lazily initialize all four shards.
    for i in 0..4u64 {
        let start = i * 1024;
        let out = pool
            .read_ranges(f.path(), None, &[start..start + 1024])
            .await
            .unwrap();
        assert_eq!(
            out[0].as_ref(),
            &data[start as usize..start as usize + 1024]
        );
    }
    // Let mock worker threads finish exiting.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let diags = pool.diagnostics();
    assert_eq!(diags.iter().filter(|d| d.is_some()).count(), 4);
    assert!(diags.iter().all(|d| {
        d.as_ref()
            .is_some_and(|d| d.available_ring_permits == 16 && !d.reaper_dead)
    }));

    let before = cpu_time_ms();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let after = cpu_time_ms();
    let used = after - before;
    assert!(
        used < 10.0,
        "idle reaper CPU time too high: {used:.3} ms over 600 ms"
    );

    drop(pool);
    assert_eq!(counters.live_iors(), 0);
    assert_eq!(counters.live_iovs(), 0);
    drop(norm);
    drop(f);
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![allow(clippy::single_range_in_vec_init, clippy::field_reassign_with_default)]

//! T9: randomized timeout/cancel chaos stress (5,000 rounds) with
//! offset-dependent file contents to detect any DMA UAF / stale overwrite.

use std::ffi::CString;
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hf3fs_usrbio_sys::{
    CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio, UsrBioSys,
};
use lance_3fs::{ThreeFsConfig, UsrBioReactorPool};
use tempfile::NamedTempFile;

fn pattern_byte(offset: u64) -> u8 {
    ((offset.wrapping_mul(131) ^ (offset >> 7)) & 0xFF) as u8
}

fn pattern_file(len: usize) -> NamedTempFile {
    let mut f = NamedTempFile::new().unwrap();
    let mut buf = vec![0u8; (1024 * 1024).min(len.max(1))];
    let mut pos = 0usize;
    while pos < len {
        let n = buf.len().min(len - pos);
        for (i, b) in buf[..n].iter_mut().enumerate() {
            *b = pattern_byte((pos + i) as u64);
        }
        f.write_all(&buf[..n]).unwrap();
        pos += n;
    }
    f.flush().unwrap();
    f
}

fn next_rand(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    x.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

async fn wait_until<F: Fn() -> bool>(timeout: Duration, what: &str, f: F) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("wait_until timed out: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_cancel_zero_dma_uaf() {
    let faults = Arc::new(MockFaultConfig::new());
    let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
    let counters: CountersHandle = raw.counters();
    let norm = Arc::new(NormalizedUsrBio::new(raw));
    let sys: Arc<dyn UsrBioSys> = norm.clone();

    let mut cfg = ThreeFsConfig::default();
    cfg.shards = 2;
    cfg.iov_bytes = 16 * 1024 * 1024; // 12 MiB ZC + 4 MiB transient, max chunk 2 MiB
    cfg.ior_entries = 64;
    cfg.max_batched_ranges = 64;
    cfg.reaper_poll_ms = 25;
    cfg.max_cached_fds = 64;
    cfg.shutdown_drain_timeout_ms = 1000;

    faults.set_completion_delay_seed(0x9E37);
    faults.set_completion_delay(Some(Duration::from_millis(2)..Duration::from_millis(12)));
    faults.set_shuffle_completions(true);

    let pool = UsrBioReactorPool::new(cfg, sys, CString::new("/mock/3fs").unwrap()).unwrap();

    const FILE_LEN: usize = 16 * 1024 * 1024;
    let file = pattern_file(FILE_LEN);
    let path = std::path::PathBuf::from(file.path());

    // Warm both shards and exercise a multi-chunk transient stripe (> 12 MiB ZC) on each.
    const STRIPE_LEN: usize = 12 * 1024 * 1024 + 4096;
    for i in 0..2u64 {
        let start = i * 65536;
        let range: Range<u64> = start..start + STRIPE_LEN as u64;
        let out = pool
            .read_ranges(&path, None, std::slice::from_ref(&range))
            .await
            .unwrap();
        assert_eq!(out[0].len(), STRIPE_LEN);
        for (j, &b) in out[0].iter().enumerate() {
            assert_eq!(b, pattern_byte(range.start + j as u64));
        }
    }

    let path = Arc::new(path);
    let mut handles = Vec::new();
    for task_id in 0..24u64 {
        let pool = Arc::clone(&pool);
        let path = Arc::clone(&path);
        handles.push(tokio::spawn(async move {
            let mut rng = 0x1234_5678_9ABC_DEF1u64 ^ (task_id + 1).wrapping_mul(0x9E37_79B9);
            let cancel_task = task_id % 2 == 0;
            let rounds = if task_id < 5000 % 24 { 209 } else { 208 };
            for _ in 0..rounds {
                let num_ranges = 2 + (next_rand(&mut rng) % 3) as usize; // 2..=4
                let mut ranges = Vec::with_capacity(num_ranges);
                let mut expected: Vec<(u64, usize)> = Vec::with_capacity(num_ranges);
                for _ in 0..num_ranges {
                    let choice = next_rand(&mut rng) % 2000;
                    let len = if choice == 0 {
                        STRIPE_LEN // rare multi-chunk transient stripe
                    } else if choice < 200 {
                        1 + (next_rand(&mut rng) % 16_384) as usize
                    } else {
                        1 + (next_rand(&mut rng) % 512) as usize
                    };
                    let max_start = (FILE_LEN - len) as u64;
                    let start = next_rand(&mut rng) % (max_start + 1);
                    ranges.push(start..start + len as u64);
                    expected.push((start, len));
                }
                let timed = cancel_task || next_rand(&mut rng).is_multiple_of(4);
                let result = if timed {
                    let ms = 1 + (next_rand(&mut rng) % 6);
                    tokio::time::timeout(
                        Duration::from_millis(ms),
                        pool.read_ranges(&path, None, &ranges),
                    )
                    .await
                } else {
                    Ok(pool.read_ranges(&path, None, &ranges).await)
                };
                match result {
                    Ok(Ok(out)) => {
                        assert_eq!(out.len(), expected.len());
                        for (bytes, &(start, len)) in out.iter().zip(expected.iter()) {
                            assert_eq!(bytes.len(), len);
                            for (j, &b) in bytes.iter().enumerate() {
                                assert_eq!(
                                    b,
                                    pattern_byte(start + j as u64),
                                    "byte corruption in task {task_id} at {start}+{j}"
                                );
                            }
                        }
                        // Hold the returned bytes across a slow in-flight DMA
                        // window, then verify they were not overwritten.
                        tokio::time::sleep(Duration::from_millis(8)).await;
                        for (bytes, &(start, _)) in out.iter().zip(expected.iter()) {
                            for (j, &b) in bytes.iter().enumerate() {
                                assert_eq!(
                                    b,
                                    pattern_byte(start + j as u64),
                                    "post-sleep corruption in task {task_id}"
                                );
                            }
                        }
                    }
                    Ok(Err(e)) => {
                        // In-flight cancellation/late failure is allowed, but
                        // local validation/internal bugs should not appear.
                        let msg = e.to_string();
                        assert!(
                            !msg.contains("internal lance-3fs error"),
                            "unexpected internal error in chaos: {msg}"
                        );
                    }
                    Err(_elapsed) => {}
                }
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    wait_until(
        Duration::from_secs(8),
        "all shards drained and clean",
        || {
            let diags = pool.diagnostics();
            diags.iter().all(|d| {
                d.as_ref().is_none_or(|d| {
                    d.allocated_zc_pages == 0
                        && d.allocated_transient_pages == 0
                        && d.available_ring_permits == 64
                        && d.stats.spurious_cqe_count == 0
                        && d.stats.reaper_errors == 0
                })
            })
        },
    )
    .await;
    let diags = pool.diagnostics();
    let abandoned: usize = diags
        .iter()
        .filter_map(|d| d.as_ref().map(|d| d.stats.reaped_abandoned_ios))
        .sum();
    let stripes: usize = diags
        .iter()
        .filter_map(|d| d.as_ref().map(|d| d.stats.stripe_reads))
        .sum();
    assert!(abandoned > 0, "expected at least one abandoned I/O");
    assert!(stripes > 0, "expected at least one transient stripe");

    drop(pool);
    wait_until(Duration::from_secs(2), "counters zero after drop", || {
        counters.live_iors() == 0 && counters.live_iovs() == 0 && counters.live_reg_fds() == 0
    })
    .await;
    assert_eq!(norm.raw().destroy_with_inflight_errors(), 0);
    assert_eq!(norm.raw().double_destroy_errors(), 0);
    drop(norm);
    drop(file);
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Single-threaded `harness = false` fork safety integration test.
//!
//! Verifies two things across a real `libc::fork()`:
//! 1. Child entry points return `ForkViolation` with actionable guidance.
//! 2. Child `Drop` of `IovSliceLease` / `IovPageArena` skips the 3FS C
//!    `iovdestroy` call; observed through a `MAP_SHARED` counter page so
//!    copy-on-write cannot mask a child invocation.

use std::ffi::CString;
use std::sync::Arc;

use bytes::Bytes;
use hf3fs_usrbio_sys::{MockRawUsrBio, NormalizedUsrBio, UsrBioSys};
use lance_3fs::ThreeFsError;
use lance_3fs::iov_pool::IovPageArena;

fn main() {
    let raw = MockRawUsrBio::new();
    let counters = raw.counters();
    let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
    let mount = CString::new("/mock/3fs").unwrap();
    let arena =
        IovPageArena::create(Arc::clone(&sys), &mount, 8 * 1024 * 1024, -1).expect("create arena");
    let lease = arena
        .try_alloc_zero_copy(4096)
        .expect("alloc zc")
        .expect("zc lease");
    let bytes = Bytes::from_owner(lease);

    assert_eq!(counters.iov_create_calls(), 1);
    assert_eq!(counters.iov_destroy_calls(), 0);
    assert_eq!(counters.live_iovs(), 1);

    // SAFETY: single-threaded process (harness = false main, no worker threads).
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        // Child process: no threads were spawned before fork, so normal Rust
        // code (drop / locks) is safe; exit via _exit to skip leftovers.
        let res = arena.try_alloc_zero_copy(4096);
        let violated = match &res {
            Err(ThreeFsError::ForkViolation {
                owner_pid,
                current_pid,
            }) => {
                assert_ne!(owner_pid, current_pid);
                res.as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains("multiprocessing_context='spawn'")
            }
            _ => false,
        };
        if !violated {
            unsafe { libc::_exit(11) };
        }
        // Drop lease Bytes and arena in child; must NOT call iovdestroy.
        drop(bytes);
        drop(arena);
        // Do NOT drop MockRawUsrBio / counters handle; exit immediately.
        unsafe { libc::_exit(0) };
    }

    // Parent: wait for child.
    let mut status: libc::c_int = 0;
    let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
    assert_eq!(waited, pid, "waitpid failed");
    assert!(
        libc::WIFEXITED(status),
        "child did not exit normally (status={status})"
    );
    let code = libc::WEXITSTATUS(status);
    if code != 0 {
        eprintln!("fork_safety: child failed with exit code {code}");
        std::process::exit(1);
    }

    // Child drop must not have destroyed the parent's iov.
    assert_eq!(counters.iov_destroy_calls(), 0);
    assert_eq!(counters.live_iovs(), 1);

    // Parent arena remains fully usable after the child exited.
    let lease2 = arena
        .try_alloc_zero_copy(8192)
        .expect("alloc zc after fork")
        .expect("zc lease after fork");
    let bytes2 = Bytes::from_owner(lease2);
    assert_eq!(bytes2.len(), 8192);
    drop(bytes2);

    // Drop parent's bytes and arena; now iovdestroy runs exactly once.
    drop(bytes);
    drop(arena);
    assert_eq!(counters.iov_destroy_calls(), 1);
    assert_eq!(counters.live_iovs(), 0);

    // Counters handle is independent of MockRawUsrBio lifetime.
    drop(sys);
    assert_eq!(counters.iov_destroy_calls(), 1);
}

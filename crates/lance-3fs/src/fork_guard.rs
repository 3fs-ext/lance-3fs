// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Process-identity guard against sharing USRBIO resources across `fork()`.
//!
//! Two semantics:
//! - [`PidGuard::check_in_owner_process`]: read/allocate entry points return an
//!   actionable error when called from a forked child.
//! - [`PidGuard::is_owner_process`]: `Drop` / destroy / dereg paths silently
//!   skip 3FS C cleanup calls in a forked child so the parent's `/dev/shm`
//!   mapping and iov symlink stay intact.

use libc::pid_t;

use crate::error::ThreeFsError;

#[derive(Debug, Clone, Copy)]
pub struct PidGuard {
    owner_pid: pid_t,
}

impl PidGuard {
    #[inline]
    pub fn new() -> Self {
        Self {
            owner_pid: Self::current_pid(),
        }
    }

    #[inline]
    pub fn current_pid() -> pid_t {
        // SAFETY: getpid is always safe.
        unsafe { libc::getpid() }
    }

    #[inline]
    pub fn owner_pid(&self) -> pid_t {
        self.owner_pid
    }

    /// Drop / destroy / dereg_fd path gate: only the creating process may invoke
    /// 3FS C destroy/dereg functions.
    #[inline]
    pub fn is_owner_process(&self) -> bool {
        Self::current_pid() == self.owner_pid
    }

    /// Read / open / allocate entry point gate: a forked child gets an
    /// actionable error instead of touching inherited shared memory rings.
    #[inline]
    pub fn check_in_owner_process(&self) -> Result<(), ThreeFsError> {
        let current_pid = Self::current_pid();
        if current_pid == self.owner_pid {
            Ok(())
        } else {
            Err(ThreeFsError::ForkViolation {
                owner_pid: self.owner_pid,
                current_pid,
            })
        }
    }
}

impl Default for PidGuard {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_process_matches() {
        let guard = PidGuard::new();
        assert!(guard.is_owner_process());
        assert!(guard.check_in_owner_process().is_ok());
        let err = ThreeFsError::ForkViolation {
            owner_pid: 111,
            current_pid: 222,
        };
        let msg = err.to_string();
        assert!(msg.contains("multiprocessing_context='spawn'"));
    }
}

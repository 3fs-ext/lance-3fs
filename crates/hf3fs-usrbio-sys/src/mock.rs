// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Deterministic in-process simulator implementing [`RawUsrBio`].
//!
//! Provides `MAP_SHARED` cross-process counters (to observe fork-child drops),
//! real anonymous-mmap iov buffers, duplicated registered fds, bounded ring
//! accounting, asynchronous `pread` completion and orthogonal fault injection.

use std::collections::{HashMap, VecDeque};
use std::ffi::{c_char, c_int, c_void};
use std::fmt;
use std::ops::Range;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::raw::{
    HF3FS_REG_FD_DUPFD, HF3FS_REG_FD_NO_DUPFD, Hf3fsCqe, Hf3fsIor, Hf3fsIov, RawUsrBio,
    ThreeFsAbiGeneration,
};

/// Layout of the shared counter page placed at offset 0 of a `MAP_SHARED`
/// anonymous mapping.
#[repr(C)]
pub struct SharedMockCounters {
    pub iov_create_calls: AtomicUsize,
    pub iov_destroy_calls: AtomicUsize,
    pub ior_create_calls: AtomicUsize,
    pub ior_destroy_calls: AtomicUsize,
    pub reg_fd_calls: AtomicUsize,
    pub dereg_fd_calls: AtomicUsize,
    pub prep_io_calls: AtomicUsize,
    pub submit_io_calls: AtomicUsize,
    pub wait_io_calls: AtomicUsize,
    pub live_iovs: AtomicUsize,
    pub live_iors: AtomicUsize,
    pub live_reg_fds: AtomicUsize,
}

impl SharedMockCounters {
    fn new_zeroed() -> Self {
        Self {
            iov_create_calls: AtomicUsize::new(0),
            iov_destroy_calls: AtomicUsize::new(0),
            ior_create_calls: AtomicUsize::new(0),
            ior_destroy_calls: AtomicUsize::new(0),
            reg_fd_calls: AtomicUsize::new(0),
            dereg_fd_calls: AtomicUsize::new(0),
            prep_io_calls: AtomicUsize::new(0),
            submit_io_calls: AtomicUsize::new(0),
            wait_io_calls: AtomicUsize::new(0),
            live_iovs: AtomicUsize::new(0),
            live_iors: AtomicUsize::new(0),
            live_reg_fds: AtomicUsize::new(0),
        }
    }
}

struct CountersPage {
    ptr: *mut SharedMockCounters,
    mapping: *mut c_void,
}

// SAFETY: the mapping is process-shared memory containing atomics only.
unsafe impl Send for CountersPage {}
unsafe impl Sync for CountersPage {}

impl Drop for CountersPage {
    fn drop(&mut self) {
        // munmap is process-local: a fork child unmapping its own VMA does not
        // affect the parent's mapping.
        unsafe {
            libc::munmap(self.mapping, 4096);
        }
    }
}

/// Cloneable, independently shareable handle to the `MAP_SHARED` counters.
#[derive(Clone)]
pub struct CountersHandle {
    inner: Arc<CountersPage>,
}

impl fmt::Debug for CountersHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountersHandle")
            .field("iov_create_calls", &self.iov_create_calls())
            .field("iov_destroy_calls", &self.iov_destroy_calls())
            .field("live_iovs", &self.live_iovs())
            .finish_non_exhaustive()
    }
}

impl CountersHandle {
    pub fn new() -> Self {
        // SAFETY: anonymous shared mapping, page aligned and zero-initialized
        // by the kernel; we place SharedMockCounters at offset 0.
        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(mapping, libc::MAP_FAILED, "mmap shared counters failed");
        let typed = mapping.cast::<SharedMockCounters>();
        assert!(
            (typed as usize).is_multiple_of(std::mem::align_of::<SharedMockCounters>()),
            "shared counters misaligned"
        );
        // SAFETY: fresh mapping, write initial value once with ptr::write (no
        // Box::from_raw / heap dealloc will ever be used on this memory).
        unsafe { ptr::write(typed, SharedMockCounters::new_zeroed()) };
        Self {
            inner: Arc::new(CountersPage {
                ptr: typed,
                mapping,
            }),
        }
    }

    pub fn shared(&self) -> &SharedMockCounters {
        // SAFETY: inner keeps the mmap alive while &self is valid.
        unsafe { &*self.inner.ptr }
    }

    pub fn iov_create_calls(&self) -> usize {
        self.shared().iov_create_calls.load(Ordering::SeqCst)
    }
    pub fn iov_destroy_calls(&self) -> usize {
        self.shared().iov_destroy_calls.load(Ordering::SeqCst)
    }
    pub fn ior_create_calls(&self) -> usize {
        self.shared().ior_create_calls.load(Ordering::SeqCst)
    }
    pub fn ior_destroy_calls(&self) -> usize {
        self.shared().ior_destroy_calls.load(Ordering::SeqCst)
    }
    pub fn reg_fd_calls(&self) -> usize {
        self.shared().reg_fd_calls.load(Ordering::SeqCst)
    }
    pub fn dereg_fd_calls(&self) -> usize {
        self.shared().dereg_fd_calls.load(Ordering::SeqCst)
    }
    pub fn prep_io_calls(&self) -> usize {
        self.shared().prep_io_calls.load(Ordering::SeqCst)
    }
    pub fn submit_io_calls(&self) -> usize {
        self.shared().submit_io_calls.load(Ordering::SeqCst)
    }
    pub fn wait_io_calls(&self) -> usize {
        self.shared().wait_io_calls.load(Ordering::SeqCst)
    }
    pub fn live_iovs(&self) -> usize {
        self.shared().live_iovs.load(Ordering::SeqCst)
    }
    pub fn live_iors(&self) -> usize {
        self.shared().live_iors.load(Ordering::SeqCst)
    }
    pub fn live_reg_fds(&self) -> usize {
        self.shared().live_reg_fds.load(Ordering::SeqCst)
    }
}

impl Default for CountersHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// One successful `prep_io` request recorded by the optional test probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedPrepIo {
    pub fd: c_int,
    pub offset: usize,
    pub len: u64,
}

/// Orthogonal fault injection switches shared with background workers.
#[derive(Debug)]
pub struct MockFaultConfig {
    inject_wait_eintr_once: AtomicBool,
    fail_nth_prep_once: Mutex<Option<(usize, i32)>>,
    prep_counter: AtomicUsize,
    fail_next_submit_once: Mutex<Option<i32>>,
    fail_next_reg_fd_once: Mutex<Option<i32>>,
    fail_next_iov_create_once: Mutex<Option<i32>>,
    fail_next_wait_once: Mutex<Option<i32>>,
    execute_prepped_on_submit_error: AtomicBool,
    completion_delay_range: Mutex<Option<Range<Duration>>>,
    shuffle_completions: AtomicBool,
    short_read_max_bytes: AtomicUsize,  // 0 = disabled
    short_write_max_bytes: AtomicUsize, // 0 = disabled
    inject_cqe_errno_once: AtomicI32,   // 0 = disabled, positive errno
    prng_state: std::sync::atomic::AtomicU64,
}

impl Default for MockFaultConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MockFaultConfig {
    pub fn new() -> Self {
        Self {
            inject_wait_eintr_once: AtomicBool::new(false),
            fail_nth_prep_once: Mutex::new(None),
            prep_counter: AtomicUsize::new(0),
            fail_next_submit_once: Mutex::new(None),
            fail_next_reg_fd_once: Mutex::new(None),
            fail_next_iov_create_once: Mutex::new(None),
            fail_next_wait_once: Mutex::new(None),
            execute_prepped_on_submit_error: AtomicBool::new(false),
            completion_delay_range: Mutex::new(None),
            shuffle_completions: AtomicBool::new(false),
            short_read_max_bytes: AtomicUsize::new(0),
            short_write_max_bytes: AtomicUsize::new(0),
            inject_cqe_errno_once: AtomicI32::new(0),
            prng_state: std::sync::atomic::AtomicU64::new(0x9E37_79B9_7F4A_7C15),
        }
    }

    pub fn fail_next_reg_fd_once(&self, errno: i32) {
        *self.fail_next_reg_fd_once.lock().unwrap() = Some(errno);
    }

    pub fn fail_next_iov_create_once(&self, errno: i32) {
        *self.fail_next_iov_create_once.lock().unwrap() = Some(errno);
    }

    pub fn fail_next_wait_once(&self, errno: i32) {
        *self.fail_next_wait_once.lock().unwrap() = Some(errno);
    }

    pub fn set_completion_delay_seed(&self, seed: u64) {
        self.prng_state
            .store(if seed == 0 { 1 } else { seed }, Ordering::SeqCst);
    }

    pub fn set_inject_wait_eintr_once(&self) {
        self.inject_wait_eintr_once.store(true, Ordering::SeqCst);
    }

    pub fn fail_nth_prep_once(&self, n: usize, errno: i32) {
        *self.fail_nth_prep_once.lock().unwrap() = Some((n, errno));
        self.prep_counter.store(0, Ordering::SeqCst);
    }

    pub fn reset_prep_counter(&self) {
        self.prep_counter.store(0, Ordering::SeqCst);
    }

    pub fn fail_next_submit_once(&self, errno: i32) {
        *self.fail_next_submit_once.lock().unwrap() = Some(errno);
    }

    pub fn set_execute_prepped_on_submit_error(&self, execute: bool) {
        self.execute_prepped_on_submit_error
            .store(execute, Ordering::SeqCst);
    }

    pub fn set_completion_delay(&self, delay: Option<Range<Duration>>) {
        *self.completion_delay_range.lock().unwrap() = delay;
    }

    pub fn set_shuffle_completions(&self, shuffle: bool) {
        self.shuffle_completions.store(shuffle, Ordering::SeqCst);
    }

    pub fn set_short_read_max_bytes(&self, max: Option<usize>) {
        self.short_read_max_bytes
            .store(max.unwrap_or(0), Ordering::SeqCst);
    }

    pub fn set_short_write_max_bytes(&self, max: Option<usize>) {
        self.short_write_max_bytes
            .store(max.unwrap_or(0), Ordering::SeqCst);
    }

    /// Set a one-shot positive errno to return as a failed CQE result.
    pub fn inject_cqe_errno_once(&self, errno: i32) {
        self.inject_cqe_errno_once
            .store(errno.max(0), Ordering::SeqCst);
    }

    fn take_fail_nth_prep(&self, seq: usize) -> Option<i32> {
        let mut guard = self.fail_nth_prep_once.lock().unwrap();
        if let Some((n, errno)) = *guard
            && seq == n
        {
            *guard = None;
            return Some(errno);
        }
        None
    }

    fn take_fail_next_submit(&self) -> Option<i32> {
        self.fail_next_submit_once.lock().unwrap().take()
    }

    fn next_rand(&self) -> u64 {
        // xorshift64*
        let mut x = self.prng_state.load(Ordering::SeqCst);
        if x == 0 {
            x = 0x9E37_79B9_7F4A_7C15;
        }
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.prng_state.store(x, Ordering::SeqCst);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn sample_delay(&self) -> Duration {
        let guard = self.completion_delay_range.lock().unwrap();
        match guard.as_ref() {
            Some(range) => {
                let start = range.start;
                let delta = range.end.saturating_sub(start);
                let nanos = delta.as_nanos();
                if nanos == 0 {
                    start
                } else {
                    let offset = (self.next_rand() as u128) % nanos;
                    start + Duration::from_nanos(offset as u64)
                }
            }
            None => Duration::ZERO,
        }
    }

    fn take_fail_next_reg_fd(&self) -> Option<i32> {
        self.fail_next_reg_fd_once.lock().unwrap().take()
    }

    fn take_fail_next_iov_create(&self) -> Option<i32> {
        self.fail_next_iov_create_once.lock().unwrap().take()
    }

    fn take_fail_next_wait(&self) -> Option<i32> {
        self.fail_next_wait_once.lock().unwrap().take()
    }

    fn take_cqe_errno(&self) -> Option<i32> {
        let v = self.inject_cqe_errno_once.swap(0, Ordering::SeqCst);
        (v > 0).then_some(v)
    }
}

struct MockSqe {
    slot: usize,
    ptr: *mut u8,
    len: u64,
    off: usize,
    fd: c_int,
    userdata: *const c_void,
}

// SAFETY: `ptr` points into an iov that the caller keeps alive until the CQE
// is reaped; the worker only performs pread into that buffer.
unsafe impl Send for MockSqe {}

struct IorInner {
    entries: usize,
    for_read: bool,
    prep_queue: VecDeque<MockSqe>,
    in_flight: usize,
    ready_cqes: VecDeque<Hf3fsCqe>,
    free_slots: VecDeque<usize>,
}

struct MockIorState {
    inner: Mutex<IorInner>,
    cv: Condvar,
}

impl MockIorState {
    fn new(entries: usize, for_read: bool) -> Self {
        Self {
            inner: Mutex::new(IorInner {
                entries,
                for_read,
                prep_queue: VecDeque::with_capacity(entries),
                in_flight: 0,
                ready_cqes: VecDeque::with_capacity(entries),
                free_slots: (0..entries).collect(),
            }),
            cv: Condvar::new(),
        }
    }
}

/// Registered-fd table entry in the mock.
#[derive(Debug, Clone, Copy)]
pub struct RegFdEntry {
    pub dup_fd: c_int,
    pub access_mode: c_int,
    pub orig_ino: libc::ino_t,
    pub orig_dev: libc::dev_t,
    pub last_flags: u64,
}

type RegFds = Arc<Mutex<HashMap<c_int, RegFdEntry>>>;

/// Mock implementation of the raw 3FS USRBIO C ABI.
pub struct MockRawUsrBio {
    counters: CountersHandle,
    faults: Arc<MockFaultConfig>,
    iovs: Mutex<HashMap<usize, (usize, usize)>>,
    reg_fds: RegFds,
    iors: Mutex<HashMap<usize, Arc<MockIorState>>>,
    next_iov_handle: AtomicUsize,
    next_ior_handle: AtomicUsize,
    double_destroy_errors: AtomicUsize,
    destroy_with_inflight_errors: AtomicUsize,
    is_hf3fs: AtomicBool,
    mount_point: Mutex<Option<Vec<u8>>>,
    recorded_prep_ios: Mutex<Option<Vec<RecordedPrepIo>>>,
    recorded_ior_flags: Mutex<Vec<(bool, u64)>>,
    abi_generation: Mutex<ThreeFsAbiGeneration>,
}

impl fmt::Debug for MockRawUsrBio {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockRawUsrBio")
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

impl Default for MockRawUsrBio {
    fn default() -> Self {
        Self::new()
    }
}

impl MockRawUsrBio {
    pub fn new() -> Self {
        Self::with_faults(Arc::new(MockFaultConfig::new()))
    }

    pub fn with_faults(faults: Arc<MockFaultConfig>) -> Self {
        Self {
            counters: CountersHandle::new(),
            faults,
            iovs: Mutex::new(HashMap::new()),
            reg_fds: Arc::new(Mutex::new(HashMap::new())),
            iors: Mutex::new(HashMap::new()),
            next_iov_handle: AtomicUsize::new(0),
            next_ior_handle: AtomicUsize::new(0),
            double_destroy_errors: AtomicUsize::new(0),
            destroy_with_inflight_errors: AtomicUsize::new(0),
            is_hf3fs: AtomicBool::new(true),
            mount_point: Mutex::new(Some(b"/mock/3fs".to_vec())),
            recorded_prep_ios: Mutex::new(None),
            recorded_ior_flags: Mutex::new(Vec::new()),
            abi_generation: Mutex::new(ThreeFsAbiGeneration::Main),
        }
    }

    pub fn counters(&self) -> CountersHandle {
        self.counters.clone()
    }

    pub fn faults(&self) -> Arc<MockFaultConfig> {
        self.faults.clone()
    }

    pub fn double_destroy_errors(&self) -> usize {
        self.double_destroy_errors.load(Ordering::SeqCst)
    }

    pub fn destroy_with_inflight_errors(&self) -> usize {
        self.destroy_with_inflight_errors.load(Ordering::SeqCst)
    }

    pub fn set_is_hf3fs(&self, value: bool) {
        self.is_hf3fs.store(value, Ordering::SeqCst);
    }

    pub fn set_mount_point(&self, mount: Option<&str>) {
        *self.mount_point.lock().unwrap() = mount.map(|s| s.as_bytes().to_vec());
    }

    /// Switch the simulated USRBIO ABI generation (default: `Main`).
    pub fn set_abi_generation(&self, generation: ThreeFsAbiGeneration) {
        *self.abi_generation.lock().unwrap() = generation;
    }

    pub fn reset_prep_counter(&self) {
        self.faults.reset_prep_counter();
    }

    pub fn set_record_prep_ios(&self, enabled: bool) {
        let mut guard = self.recorded_prep_ios.lock().unwrap();
        if enabled {
            if guard.is_none() {
                *guard = Some(Vec::new());
            }
        } else {
            *guard = None;
        }
    }

    pub fn drain_recorded_prep_ios(&self) -> Vec<RecordedPrepIo> {
        let mut guard = self.recorded_prep_ios.lock().unwrap();
        match guard.as_mut() {
            Some(records) => std::mem::take(records),
            None => Vec::new(),
        }
    }

    /// Flags recorded for the currently registered `fd`, if still registered.
    pub fn last_reg_fd_flags(&self, fd: c_int) -> Option<u64> {
        self.reg_fds
            .lock()
            .unwrap()
            .get(&fd)
            .map(|entry| entry.last_flags)
    }

    /// All `(for_read, flags)` passed to `raw_iorcreate4` since last clear.
    pub fn recorded_ior_flags(&self) -> Vec<(bool, u64)> {
        self.recorded_ior_flags.lock().unwrap().clone()
    }

    pub fn clear_recorded_ior_flags(&self) {
        self.recorded_ior_flags.lock().unwrap().clear();
    }

    fn get_ior(&self, ior: *const Hf3fsIor) -> Option<Arc<MockIorState>> {
        if ior.is_null() {
            return None;
        }
        // SAFETY: caller passed a valid ior for this call.
        let ior_ref = unsafe { &*ior };
        let handle = ior_ref.iorh as usize;
        if handle == 0 {
            return None;
        }
        self.iors.lock().unwrap().get(&handle).cloned()
    }
}

fn spawn_batch_worker(
    state: Arc<MockIorState>,
    mut pending: Vec<MockSqe>,
    faults: Arc<MockFaultConfig>,
    reg_fds: RegFds,
) {
    std::thread::spawn(move || {
        let for_read = {
            let inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.for_read
        };
        let delay = faults.sample_delay();
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        if faults.shuffle_completions.load(Ordering::SeqCst) {
            // Deterministic Fisher-Yates using the mock PRNG.
            for i in (1..pending.len()).rev() {
                let j = (faults.next_rand() as usize) % (i + 1);
                pending.swap(i, j);
            }
        }
        for sqe in pending {
            let result = if let Some(errno) = faults.take_cqe_errno() {
                -(errno as i64)
            } else {
                let entry = reg_fds.lock().unwrap().get(&sqe.fd).copied();
                match entry {
                    None => -(libc::EBADF as i64),
                    Some(entry) => {
                        // Emulate `usrbio_enforce_access = true`: the original
                        // fd must still be open and refer to the same inode.
                        let mut st: libc::stat = unsafe { std::mem::zeroed() };
                        // SAFETY: valid stat buffer; fstat only reads metadata.
                        let stat_rc = unsafe { libc::fstat(sqe.fd, &mut st) };
                        if stat_rc < 0 || st.st_dev != entry.orig_dev || st.st_ino != entry.orig_ino
                        {
                            -(libc::EPERM as i64)
                        } else {
                            let max_short = if for_read {
                                faults.short_read_max_bytes.load(Ordering::SeqCst)
                            } else {
                                faults.short_write_max_bytes.load(Ordering::SeqCst)
                            };
                            let wanted = if max_short > 0 {
                                sqe.len.min(max_short as u64)
                            } else {
                                sqe.len
                            };
                            // SAFETY: ptr/len were validated against the iov at
                            // prep_io time and remain valid until CQE reap;
                            // `dup_fd` is owned by the registered-fd table.
                            let rc = unsafe {
                                if for_read {
                                    libc::pread(
                                        entry.dup_fd,
                                        sqe.ptr.cast::<c_void>(),
                                        wanted as usize,
                                        sqe.off as libc::off_t,
                                    )
                                } else {
                                    libc::pwrite(
                                        entry.dup_fd,
                                        sqe.ptr.cast::<c_void>(),
                                        wanted as usize,
                                        sqe.off as libc::off_t,
                                    )
                                }
                            };
                            if rc < 0 {
                                -((std::io::Error::last_os_error()
                                    .raw_os_error()
                                    .unwrap_or(libc::EIO)) as i64)
                            } else {
                                rc as i64
                            }
                        }
                    }
                }
            };
            let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.in_flight = inner.in_flight.saturating_sub(1);
            inner.ready_cqes.push_back(Hf3fsCqe {
                index: sqe.slot as i32,
                reserved: 0,
                result,
                userdata: sqe.userdata,
            });
            state.cv.notify_all();
        }
    });
}

impl RawUsrBio for MockRawUsrBio {
    fn abi_generation(&self) -> ThreeFsAbiGeneration {
        *self.abi_generation.lock().unwrap()
    }

    unsafe fn raw_is_hf3fs(&self, fd: c_int) -> bool {
        fd >= 0 && self.is_hf3fs.load(Ordering::SeqCst)
    }

    unsafe fn raw_extract_mount_point(
        &self,
        buf: *mut c_char,
        size: c_int,
        _path: *const c_char,
    ) -> c_int {
        let guard = self.mount_point.lock().unwrap();
        let Some(mp) = guard.as_ref() else {
            return -1;
        };
        let need = mp.len() as c_int + 1;
        if size > 0 && (mp.len() as c_int) < size && !buf.is_null() {
            for (i, b) in mp.iter().enumerate() {
                // SAFETY: size > mp.len() checked above.
                unsafe { *buf.add(i) = *b as c_char };
            }
            // SAFETY: one extra byte for NUL is within `size`.
            unsafe { *buf.add(mp.len()) = 0 };
        }
        need
    }

    unsafe fn raw_reg_fd(&self, fd: c_int, flags: u64) -> c_int {
        if fd < 0 {
            return libc::EBADF;
        }
        let abi = self.abi_generation();
        let mut table = self.reg_fds.lock().unwrap();
        if table.contains_key(&fd) {
            return libc::EINVAL;
        }
        if let Some(errno) = self.faults.take_fail_next_reg_fd() {
            return errno.max(1);
        }
        // SAFETY: fcntl F_GETFL reads file status flags for a valid fd.
        let status = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if status < 0 {
            return std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EBADF);
        }
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: valid stat buffer; fstat only reads metadata.
        if unsafe { libc::fstat(fd, &mut st) } < 0 {
            return std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EBADF);
        }
        // The mock keeps an internal duplicate so async reads stay safe even
        // if the caller closes the original fd; the return code follows the
        // selected ABI generation.
        // SAFETY: libc dup on a valid fd; returns -1 on error.
        let dup_fd = unsafe { libc::dup(fd) };
        if dup_fd < 0 {
            return std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EMFILE);
        }
        let dup_requested = match abi {
            ThreeFsAbiGeneration::Main => true,
            ThreeFsAbiGeneration::Vnext => {
                (flags & HF3FS_REG_FD_DUPFD) != 0 && (flags & HF3FS_REG_FD_NO_DUPFD) == 0
            }
        };
        table.insert(
            fd,
            RegFdEntry {
                dup_fd,
                access_mode: status & libc::O_ACCMODE,
                orig_ino: st.st_ino,
                orig_dev: st.st_dev,
                last_flags: flags,
            },
        );
        self.counters
            .shared()
            .reg_fd_calls
            .fetch_add(1, Ordering::SeqCst);
        self.counters
            .shared()
            .live_reg_fds
            .fetch_add(1, Ordering::SeqCst);
        if dup_requested { -dup_fd } else { 0 }
    }

    unsafe fn raw_dereg_fd(&self, fd: c_int) {
        let removed = self.reg_fds.lock().unwrap().remove(&fd);
        if let Some(entry) = removed {
            // SAFETY: dup_fd is owned by the table entry.
            unsafe { libc::close(entry.dup_fd) };
            self.counters
                .shared()
                .dereg_fd_calls
                .fetch_add(1, Ordering::SeqCst);
            self.counters
                .shared()
                .live_reg_fds
                .fetch_sub(1, Ordering::SeqCst);
        }
    }

    unsafe fn raw_iovcreate(
        &self,
        iov: *mut Hf3fsIov,
        mp: *const c_char,
        size: usize,
        block_size: usize,
        numa: c_int,
    ) -> c_int {
        if iov.is_null() {
            return -libc::EINVAL;
        }
        if size == 0 || !size.is_multiple_of(4096) || block_size != 0 {
            return -libc::EINVAL;
        }
        if let Some(errno) = self.faults.take_fail_next_iov_create() {
            return -errno.max(1);
        }
        // SAFETY: anonymous mmap of `size` bytes; page aligned.
        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if mapping == libc::MAP_FAILED {
            return -std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO);
        }
        let handle = self.next_iov_handle.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut table = self.iovs.lock().unwrap();
            table.insert(handle, (mapping as usize, size));
        }
        // SAFETY: caller passed a valid writable iov pointer.
        let iov_ref = unsafe { &mut *iov };
        iov_ref.base = mapping.cast::<u8>();
        iov_ref.iovh = handle as *mut c_void;
        iov_ref.id = [0u8; 16];
        iov_ref.id[..8].copy_from_slice(&(handle as u64).to_le_bytes());
        iov_ref.mount_point = [0; 256];
        if !mp.is_null() {
            // SAFETY: mp is a NUL-terminated mount point string.
            let cstr = unsafe { std::ffi::CStr::from_ptr(mp) };
            let bytes = cstr.to_bytes();
            let n = bytes.len().min(255);
            for (i, b) in bytes[..n].iter().enumerate() {
                iov_ref.mount_point[i] = *b as c_char;
            }
        }
        iov_ref.size = size;
        iov_ref.block_size = 0;
        iov_ref.numa = numa;
        self.counters
            .shared()
            .iov_create_calls
            .fetch_add(1, Ordering::SeqCst);
        self.counters
            .shared()
            .live_iovs
            .fetch_add(1, Ordering::SeqCst);
        0
    }

    unsafe fn raw_iovdestroy(&self, iov: *mut Hf3fsIov) {
        if iov.is_null() {
            return;
        }
        // SAFETY: caller passed a valid iov pointer.
        let iov_ref = unsafe { &mut *iov };
        let handle = iov_ref.iovh as usize;
        if handle == 0 {
            return;
        }
        let removed = self.iovs.lock().unwrap().remove(&handle);
        match removed {
            Some((base, size)) => {
                // SAFETY: base/size came from mmap in iovcreate.
                unsafe { libc::munmap(base as *mut c_void, size) };
                iov_ref.base = ptr::null_mut();
                iov_ref.iovh = ptr::null_mut();
                iov_ref.size = 0;
                iov_ref.block_size = 0;
                self.counters
                    .shared()
                    .iov_destroy_calls
                    .fetch_add(1, Ordering::SeqCst);
                self.counters
                    .shared()
                    .live_iovs
                    .fetch_sub(1, Ordering::SeqCst);
            }
            None => {
                self.double_destroy_errors.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    unsafe fn raw_iorcreate4(
        &self,
        ior: *mut Hf3fsIor,
        mp: *const c_char,
        entries: c_int,
        for_read: bool,
        io_depth: c_int,
        timeout: c_int,
        numa: c_int,
        flags: u64,
    ) -> c_int {
        if ior.is_null() || entries <= 0 {
            return -libc::EINVAL;
        }
        let _ = numa;
        let handle = self.next_ior_handle.fetch_add(1, Ordering::SeqCst) + 1;
        let state = Arc::new(MockIorState::new(entries as usize, for_read));
        self.iors.lock().unwrap().insert(handle, state);
        // SAFETY: caller passed a valid writable ior pointer.
        let ior_ref = unsafe { &mut *ior };
        ior_ref.iorh = handle as *mut c_void;
        ior_ref.mount_point = [0; 256];
        if !mp.is_null() {
            // SAFETY: mp is a NUL-terminated mount point string.
            let cstr = unsafe { std::ffi::CStr::from_ptr(mp) };
            let bytes = cstr.to_bytes();
            let n = bytes.len().min(255);
            for (i, b) in bytes[..n].iter().enumerate() {
                ior_ref.mount_point[i] = *b as c_char;
            }
        }
        ior_ref.for_read = for_read;
        ior_ref.io_depth = io_depth;
        ior_ref.priority = 0;
        ior_ref.timeout = timeout;
        ior_ref.flags = flags;
        self.recorded_ior_flags
            .lock()
            .unwrap()
            .push((for_read, flags));
        self.counters
            .shared()
            .ior_create_calls
            .fetch_add(1, Ordering::SeqCst);
        self.counters
            .shared()
            .live_iors
            .fetch_add(1, Ordering::SeqCst);
        0
    }

    unsafe fn raw_iordestroy(&self, ior: *mut Hf3fsIor) {
        if ior.is_null() {
            return;
        }
        // SAFETY: caller passed a valid ior pointer.
        let ior_ref = unsafe { &mut *ior };
        let handle = ior_ref.iorh as usize;
        if handle == 0 {
            return;
        }
        let removed = self.iors.lock().unwrap().remove(&handle);
        if let Some(state) = removed {
            let inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            let occupied = inner.entries.saturating_sub(inner.free_slots.len());
            if occupied != 0 {
                self.destroy_with_inflight_errors
                    .fetch_add(1, Ordering::SeqCst);
            }
            drop(inner);
            self.counters
                .shared()
                .ior_destroy_calls
                .fetch_add(1, Ordering::SeqCst);
            self.counters
                .shared()
                .live_iors
                .fetch_sub(1, Ordering::SeqCst);
        }
        ior_ref.iorh = ptr::null_mut();
        ior_ref.mount_point = [0; 256];
        ior_ref.for_read = false;
    }

    unsafe fn raw_prep_io(
        &self,
        ior: *const Hf3fsIor,
        iov: *const Hf3fsIov,
        read: bool,
        ptr_mut: *mut c_void,
        fd: c_int,
        off: usize,
        len: u64,
        userdata: *const c_void,
    ) -> c_int {
        if iov.is_null() || ior.is_null() {
            return -libc::EINVAL;
        }
        // SAFETY: caller passed valid ior/iov pointers for this call.
        let iov_ref = unsafe { &*iov };
        if iov_ref.base.is_null() || len == 0 {
            return -libc::EINVAL;
        }
        let p = ptr_mut as usize;
        let base = iov_ref.base as usize;
        let Some(end) = p.checked_add(len as usize) else {
            return -libc::EINVAL;
        };
        if p < base || end > base.saturating_add(iov_ref.size) {
            return -libc::EINVAL;
        }
        let Some(entry) = self.reg_fds.lock().unwrap().get(&fd).copied() else {
            return -libc::EBADF;
        };
        // Match FuseIo.cc:1253-1256: reject reads on O_WRONLY and writes on
        // O_RDONLY.
        let access = entry.access_mode & libc::O_ACCMODE;
        if (read && access == libc::O_WRONLY) || (!read && access == libc::O_RDONLY) {
            return -libc::EACCES;
        }
        let Some(state) = self.get_ior(ior) else {
            return -libc::EINVAL;
        };
        let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.for_read != read {
            return -libc::EINVAL;
        }
        // One-shot mid-batch prep failure injection.
        let seq = self.faults.prep_counter.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(errno) = self.faults.take_fail_nth_prep(seq) {
            return -errno;
        }
        let Some(slot) = inner.free_slots.pop_front() else {
            return -libc::EAGAIN;
        };
        inner.prep_queue.push_back(MockSqe {
            slot,
            ptr: ptr_mut.cast::<u8>(),
            len,
            off,
            fd,
            userdata,
        });
        if let Some(records) = self.recorded_prep_ios.lock().unwrap().as_mut() {
            records.push(RecordedPrepIo {
                fd,
                offset: off,
                len,
            });
        }
        self.counters
            .shared()
            .prep_io_calls
            .fetch_add(1, Ordering::SeqCst);
        slot as c_int
    }

    unsafe fn raw_submit_ios(&self, ior: *const Hf3fsIor) -> c_int {
        let Some(state) = self.get_ior(ior) else {
            return -libc::EINVAL;
        };
        self.counters
            .shared()
            .submit_io_calls
            .fetch_add(1, Ordering::SeqCst);
        let fail_errno = self.faults.take_fail_next_submit();
        if let Some(errno) = fail_errno
            && !self
                .faults
                .execute_prepped_on_submit_error
                .load(Ordering::SeqCst)
        {
            return -errno;
        }
        let pending: Vec<MockSqe> = {
            let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.prep_queue.is_empty() {
                Vec::new()
            } else {
                let v: Vec<MockSqe> = inner.prep_queue.drain(..).collect();
                inner.in_flight += v.len();
                v
            }
        };
        if !pending.is_empty() {
            spawn_batch_worker(
                Arc::clone(&state),
                pending,
                Arc::clone(&self.faults),
                Arc::clone(&self.reg_fds),
            );
        }
        if let Some(errno) = fail_errno {
            return -errno;
        }
        0
    }

    unsafe fn raw_wait_for_ios(
        &self,
        ior: *const Hf3fsIor,
        cqes: *mut Hf3fsCqe,
        max_cqe: c_int,
        min_results: c_int,
        abs_timeout: *const libc::timespec,
    ) -> c_int {
        if cqes.is_null() || max_cqe <= 0 || min_results > max_cqe {
            return -libc::EINVAL;
        }
        let Some(state) = self.get_ior(ior) else {
            return -libc::EINVAL;
        };
        self.counters
            .shared()
            .wait_io_calls
            .fetch_add(1, Ordering::SeqCst);
        if let Some(errno) = self.faults.take_fail_next_wait() {
            return -errno.max(1);
        }
        if self
            .faults
            .inject_wait_eintr_once
            .swap(false, Ordering::SeqCst)
        {
            return -libc::EINTR;
        }
        let max_cqe = max_cqe as usize;
        let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut filled = 0usize;
        loop {
            while filled < max_cqe {
                let Some(cqe) = inner.ready_cqes.pop_front() else {
                    break;
                };
                // SAFETY: caller provided space for max_cqe CQEs.
                unsafe { *cqes.add(filled) = cqe };
                let slot = cqe.index as usize;
                if slot < inner.entries {
                    inner.free_slots.push_back(slot);
                }
                filled += 1;
            }
            if min_results <= 0 || filled >= min_results as usize {
                return filled as c_int;
            }
            if abs_timeout.is_null() {
                inner = state.cv.wait(inner).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            // Compute remaining duration against CLOCK_REALTIME.
            let mut now = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: valid pointer to libc timespec.
            if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut now) } != 0 {
                return filled as c_int;
            }
            // SAFETY: abs_timeout checked non-null above.
            let deadline = unsafe { *abs_timeout };
            let now_ns = (now.tv_sec as i128) * 1_000_000_000 + now.tv_nsec as i128;
            let deadline_ns = (deadline.tv_sec as i128) * 1_000_000_000 + deadline.tv_nsec as i128;
            let remaining = deadline_ns - now_ns;
            if remaining <= 0 {
                return filled as c_int;
            }
            let dur = Duration::new(
                (remaining / 1_000_000_000) as u64,
                (remaining % 1_000_000_000) as u32,
            );
            let (guard, _) = state
                .cv
                .wait_timeout(inner, dur)
                .unwrap_or_else(|e| e.into_inner());
            inner = guard;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::normalize::{NormalizedUsrBio, SysError, UsrBioSys};
    use crate::raw::{HF3FS_IOR_FORBID_READ_HOLES, HF3FS_IOR_STRICT_BATCH, default_ior_size};
    use std::ffi::CString;
    use std::io::Write;
    use std::os::fd::AsRawFd;

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

    fn unique_temp_path(tag: &str) -> std::path::PathBuf {
        let n = NEXT_TEMP.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!(
            "lance-3fs-mock-{}-{n}-{tag}.bin",
            std::process::id()
        ))
    }

    fn temp_file_with(data: &[u8]) -> (std::path::PathBuf, std::fs::File) {
        let path = unique_temp_path("read");
        let mut f = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        f.write_all(data).unwrap();
        f.flush().unwrap();
        let rf = std::fs::File::open(&path).unwrap();
        (path, rf)
    }

    #[test]
    fn mock_iov_and_fd_semantics() {
        let raw = MockRawUsrBio::new();
        let counters = raw.counters();
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();
        let mut iov = Hf3fsIov::zeroed();

        // block_size != 0 must be rejected.
        let err = unsafe { sys.iov_create(&mut iov, &mount, 8192, 4096, -1) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        let err = unsafe { sys.iov_create(&mut iov, &mount, 8193, 0, -1) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        unsafe { sys.iov_create(&mut iov, &mount, 8192, 0, -1) }.unwrap();
        assert_eq!(counters.iov_create_calls(), 1);
        assert_eq!(counters.live_iovs(), 1);
        assert_eq!((iov.base as usize) % 4096, 0);

        let (path, file) = temp_file_with(b"hello world");
        let fd = file.as_raw_fd();
        // reg_fd returns Ok for rc <= 0 (-dup_fd), duplicate returns positive EINVAL.
        unsafe { sys.reg_fd(fd, 0) }.unwrap();
        let err = unsafe { sys.reg_fd(fd, 0) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        assert_eq!(counters.live_reg_fds(), 1);
        unsafe { sys.dereg_fd(fd) };
        assert_eq!(counters.live_reg_fds(), 0);

        unsafe { sys.iov_destroy(&mut iov) };
        assert_eq!(counters.iov_destroy_calls(), 1);
        assert_eq!(counters.live_iovs(), 0);
        // Idempotent second destroy: iovh is null, no double_destroy error.
        unsafe { sys.iov_destroy(&mut iov) };
        assert_eq!(sys.raw().double_destroy_errors(), 0);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn mock_ring_io_min_results_and_eintr() {
        let faults = Arc::new(MockFaultConfig::new());
        let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
        let counters = raw.counters();
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();

        let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
        let (path, file) = temp_file_with(&data);
        let fd = file.as_raw_fd();
        unsafe { sys.reg_fd(fd, 0) }.unwrap();

        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 8192, 0, -1) }.unwrap();
        let mut ior = Hf3fsIor::zeroed();
        // entries = 2 to test ring-full accounting.
        unsafe { sys.ior_create4(&mut ior, &mount, 2, true, 0, 0, -1, 0) }.unwrap();

        let base = iov.base;
        let slot0 = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 100, 0x11) }.unwrap();
        let slot1 =
            unsafe { sys.prep_io(&ior, &iov, true, base.add(100), fd, 200, 300, 0x22) }.unwrap();
        assert!((0..2).contains(&slot0));
        assert!((0..2).contains(&slot1));
        // Ring occupied = queued (2) == entries -> EAGAIN.
        let err = unsafe { sys.prep_io(&ior, &iov, true, base.add(400), fd, 600, 10, 0x33) };
        assert_eq!(err, Err(SysError::Errno(libc::EAGAIN)));
        assert_eq!(counters.prep_io_calls(), 2);

        // min_results > max_cqe is rejected (both normalized wrapper and raw mock).
        let mut oversized = [Hf3fsCqe::zeroed(); 4];
        let err = unsafe { sys.wait_for_ios(&ior, &mut oversized, 5, None) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        let raw_rc = unsafe {
            sys.raw()
                .raw_wait_for_ios(&ior, oversized.as_mut_ptr(), 4, 5, std::ptr::null())
        };
        assert_eq!(raw_rc, -libc::EINVAL);

        // min_results = 0 is a non-blocking drain (may be 0 right after submit).
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let mut cqes = [Hf3fsCqe::zeroed(); 4];
        let n_nonblock = unsafe { sys.wait_for_ios(&ior, &mut cqes, 0, None) }.unwrap();
        assert!(n_nonblock <= 2);
        if n_nonblock < 2 {
            let remaining = (2 - n_nonblock) as i32;
            let deadline = current_realtime_plus(Duration::from_secs(5));
            let n = unsafe {
                sys.wait_for_ios(&ior, &mut cqes[n_nonblock..], remaining, Some(&deadline))
            }
            .unwrap();
            assert_eq!(n, 2 - n_nonblock);
        }
        for cqe in &cqes[..2] {
            let len = if cqe.userdata == 0x11usize as *const c_void {
                100
            } else {
                assert_eq!(cqe.userdata, 0x22usize as *const c_void);
                300
            };
            assert_eq!(cqe.result, len as i64);
        }
        // Verify iov contents at offsets 0..100 and 100..400.
        let slice0 = unsafe { std::slice::from_raw_parts(base, 100) };
        assert_eq!(slice0, &data[0..100]);
        let slice1 = unsafe { std::slice::from_raw_parts(base.add(100), 300) };
        assert_eq!(slice1, &data[200..500]);

        // Ring slots have been returned after reap.
        let slot2 =
            unsafe { sys.prep_io(&ior, &iov, true, base.add(400), fd, 600, 10, 0x33) }.unwrap();
        assert!((0..2).contains(&slot2));

        // submit_ios failure with execute_prepped_on_submit_error = false keeps queue.
        faults.fail_next_submit_once(libc::EIO);
        let err = unsafe { sys.submit_ios(&ior) };
        assert_eq!(err, Err(SysError::Errno(libc::EIO)));
        // Now flush the still-queued request normally; inject one EINTR to
        // exercise NormalizedUsrBio's retry loop (preserving abs_timeout).
        faults.set_inject_wait_eintr_once();
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes[..1], 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, 10);

        // inject_cqe_errno_once produces negative CQE result.
        let slot3 = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 16, 0x44) }.unwrap();
        assert!((0..2).contains(&slot3));
        faults.inject_cqe_errno_once(libc::EIO);
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes[..1], 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, -(libc::EIO as i64));

        // short read injection.
        faults.set_short_read_max_bytes(Some(8));
        let slot4 = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 16, 0x55) }.unwrap();
        assert!((0..2).contains(&slot4));
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes[..1], 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, 8);

        // fail_nth_prep injection returns -errno once.
        faults.fail_nth_prep_once(1, libc::EAGAIN);
        let err = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 8, 0x66) };
        assert_eq!(err, Err(SysError::Errno(libc::EAGAIN)));

        unsafe { sys.dereg_fd(fd) };
        unsafe { sys.ior_destroy(&mut ior) };
        assert_eq!(sys.raw().destroy_with_inflight_errors(), 0);
        unsafe { sys.iov_destroy(&mut iov) };
        assert_eq!(counters.live_iovs(), 0);
        assert_eq!(counters.live_iors(), 0);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn mock_prep_rejects_unregistered_fd_and_crossing_iov() {
        let raw = MockRawUsrBio::new();
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();
        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 4096, 0, -1) }.unwrap();
        let mut ior = Hf3fsIor::zeroed();
        unsafe { sys.ior_create4(&mut ior, &mount, 4, true, 0, 0, -1, 0) }.unwrap();
        let base = iov.base;

        // unregistered fd
        let err = unsafe { sys.prep_io(&ior, &iov, true, base, 12345, 0, 8, 1) };
        assert_eq!(err, Err(SysError::Errno(libc::EBADF)));

        let (path, file) = temp_file_with(b"0123456789abcdef");
        let fd = file.as_raw_fd();
        unsafe { sys.reg_fd(fd, 0) }.unwrap();
        // crossing iov end: ptr + len > base + size
        let err = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 4097, 1) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        // len == 0
        let err = unsafe { sys.prep_io(&ior, &iov, true, base, fd, 0, 0, 1) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));

        unsafe { sys.dereg_fd(fd) };
        unsafe { sys.ior_destroy(&mut ior) };
        unsafe { sys.iov_destroy(&mut iov) };
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn mock_vnext_reg_fd_returns_zero_and_dereg_lifecycle() {
        let raw = MockRawUsrBio::new();
        raw.set_abi_generation(ThreeFsAbiGeneration::Vnext);
        let counters = raw.counters();
        let sys = NormalizedUsrBio::new(raw);
        assert_eq!(sys.abi_generation(), ThreeFsAbiGeneration::Vnext);
        let (path, file) = temp_file_with(b"vnext-reg-fd");
        let fd = file.as_raw_fd();

        // vnext default (flags=0) registers without dup and returns 0.
        let rc = unsafe { sys.raw().raw_reg_fd(fd, 0) };
        assert_eq!(rc, 0);
        assert_eq!(sys.raw().last_reg_fd_flags(fd), Some(0));
        assert_eq!(counters.reg_fd_calls(), 1);
        assert_eq!(counters.live_reg_fds(), 1);
        // Duplicate registration is still EINVAL.
        assert_eq!(unsafe { sys.raw().raw_reg_fd(fd, 0) }, libc::EINVAL);
        // Legacy DUPFD flag still returns -dupfd under vnext.
        let (path2, file2) = temp_file_with(b"vnext-reg-fd-dup");
        let fd2 = file2.as_raw_fd();
        let rc2 = unsafe { sys.raw().raw_reg_fd(fd2, HF3FS_REG_FD_DUPFD) };
        assert!(rc2 < 0, "expected -dupfd, got {rc2}");
        assert_eq!(sys.raw().last_reg_fd_flags(fd2), Some(HF3FS_REG_FD_DUPFD));
        assert_eq!(counters.live_reg_fds(), 2);
        // NO_DUPFD wins when both flags are set.
        let (path3, file3) = temp_file_with(b"vnext-reg-fd-nodup");
        let fd3 = file3.as_raw_fd();
        let rc3 = unsafe {
            sys.raw()
                .raw_reg_fd(fd3, HF3FS_REG_FD_DUPFD | HF3FS_REG_FD_NO_DUPFD)
        };
        assert_eq!(rc3, 0);
        assert_eq!(
            sys.raw().last_reg_fd_flags(fd3),
            Some(HF3FS_REG_FD_DUPFD | HF3FS_REG_FD_NO_DUPFD)
        );
        assert_eq!(counters.live_reg_fds(), 3);

        unsafe { sys.dereg_fd(fd) };
        unsafe { sys.dereg_fd(fd2) };
        unsafe { sys.dereg_fd(fd3) };
        assert_eq!(counters.dereg_fd_calls(), 3);
        assert_eq!(counters.live_reg_fds(), 0);
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(path2);
        let _ = std::fs::remove_file(path3);
    }

    #[test]
    fn mock_write_ring_pwrite_roundtrip() {
        let raw = MockRawUsrBio::new();
        let sys = NormalizedUsrBio::new(raw);
        let counters = sys.raw().counters();
        let mount = CString::new("/mock/3fs").unwrap();

        let path = unique_temp_path("write");
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let fd = file.as_raw_fd();
        unsafe { sys.reg_fd(fd, 0) }.unwrap();
        assert_eq!(sys.raw().last_reg_fd_flags(fd), Some(0));

        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 8192, 0, -1) }.unwrap();
        let mut ior = Hf3fsIor::zeroed();
        unsafe { sys.ior_create4(&mut ior, &mount, 4, false, 0, 0, -1, 0) }.unwrap();
        let base = iov.base;

        let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        // SAFETY: `base..base+payload.len()` lies inside the 8192-byte iov.
        unsafe { std::ptr::copy_nonoverlapping(payload.as_ptr(), base, payload.len()) };
        let slot = unsafe { sys.prep_io(&ior, &iov, false, base, fd, 13, payload.len() as u64, 7) }
            .unwrap();
        assert!((0..4).contains(&slot));

        unsafe { sys.submit_ios(&ior) }.unwrap();
        let mut cqes = [Hf3fsCqe::zeroed(); 1];
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes, 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, payload.len() as i64);
        assert_eq!(cqes[0].userdata, 7usize as *const c_void);

        unsafe { sys.dereg_fd(fd) };
        unsafe { sys.ior_destroy(&mut ior) };
        unsafe { sys.iov_destroy(&mut iov) };
        drop(file);

        let on_disk = std::fs::read(&path).unwrap();
        assert_eq!(on_disk.len(), 13 + payload.len());
        assert!(on_disk[..13].iter().all(|b| *b == 0));
        assert_eq!(&on_disk[13..], payload.as_slice());
        assert_eq!(counters.live_reg_fds(), 0);
        assert_eq!(counters.live_iovs(), 0);
        assert_eq!(counters.live_iors(), 0);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn mock_access_mode_directional_and_ring_mismatch() {
        let raw = MockRawUsrBio::new();
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();
        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 4096, 0, -1) }.unwrap();
        let base = iov.base;
        let mut ior_read = Hf3fsIor::zeroed();
        unsafe { sys.ior_create4(&mut ior_read, &mount, 4, true, 0, 0, -1, 0) }.unwrap();
        let mut ior_write = Hf3fsIor::zeroed();
        unsafe { sys.ior_create4(&mut ior_write, &mount, 4, false, 0, 0, -1, 0) }.unwrap();

        let ro_path = unique_temp_path("ro");
        std::fs::write(&ro_path, b"readonly").unwrap();
        let ro_file = std::fs::File::open(&ro_path).unwrap();
        let ro_fd = ro_file.as_raw_fd();
        unsafe { sys.reg_fd(ro_fd, 0) }.unwrap();

        // Write on O_RDONLY -> EACCES.
        let err = unsafe { sys.prep_io(&ior_write, &iov, false, base, ro_fd, 0, 4, 1) };
        assert_eq!(err, Err(SysError::Errno(libc::EACCES)));
        // Read on O_RDONLY with read ring is allowed.
        let ok = unsafe { sys.prep_io(&ior_read, &iov, true, base, ro_fd, 0, 4, 1) };
        assert!(ok.is_ok());
        unsafe { sys.submit_ios(&ior_read) }.unwrap();
        let mut cqes = [Hf3fsCqe::zeroed(); 1];
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior_read, &mut cqes, 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, 4);
        assert_eq!(unsafe { std::slice::from_raw_parts(base, 4) }, b"read");

        let wo_path = unique_temp_path("wo");
        let wo_file = std::fs::File::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&wo_path)
            .unwrap();
        let wo_fd = wo_file.as_raw_fd();
        unsafe { sys.reg_fd(wo_fd, 0) }.unwrap();
        // Read on O_WRONLY -> EACCES.
        let err = unsafe { sys.prep_io(&ior_read, &iov, true, base, wo_fd, 0, 4, 2) };
        assert_eq!(err, Err(SysError::Errno(libc::EACCES)));

        // Direction mismatch on an O_RDWR fd -> EINVAL (access mode allowed).
        let rw_path = unique_temp_path("rw");
        let rw_file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&rw_path)
            .unwrap();
        let rw_fd = rw_file.as_raw_fd();
        unsafe { sys.reg_fd(rw_fd, 0) }.unwrap();
        let err = unsafe { sys.prep_io(&ior_write, &iov, true, base, rw_fd, 0, 4, 3) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
        let err = unsafe { sys.prep_io(&ior_read, &iov, false, base, rw_fd, 0, 4, 4) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));

        unsafe { sys.dereg_fd(ro_fd) };
        unsafe { sys.dereg_fd(wo_fd) };
        unsafe { sys.dereg_fd(rw_fd) };
        unsafe { sys.ior_destroy(&mut ior_read) };
        unsafe { sys.ior_destroy(&mut ior_write) };
        unsafe { sys.iov_destroy(&mut iov) };
        drop(ro_file);
        drop(wo_file);
        drop(rw_file);
        let _ = std::fs::remove_file(ro_path);
        let _ = std::fs::remove_file(wo_path);
        let _ = std::fs::remove_file(rw_path);
    }

    #[test]
    fn mock_early_close_and_fd_reuse_return_eperm() {
        let raw = MockRawUsrBio::new();
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();
        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 4096, 0, -1) }.unwrap();
        let base = iov.base;
        let mut ior = Hf3fsIor::zeroed();
        unsafe { sys.ior_create4(&mut ior, &mount, 4, false, 0, 0, -1, 0) }.unwrap();

        // Case 1: original fd closed before CQE -> -EPERM.
        let path1 = unique_temp_path("early-close");
        let file1 = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path1)
            .unwrap();
        let fd1 = file1.as_raw_fd();
        unsafe { sys.reg_fd(fd1, 0) }.unwrap();
        let slot = unsafe { sys.prep_io(&ior, &iov, false, base, fd1, 0, 8, 1) }.unwrap();
        assert!((0..4).contains(&slot));
        drop(file1); // closes fd1
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let mut cqes = [Hf3fsCqe::zeroed(); 1];
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes, 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, -(libc::EPERM as i64));
        unsafe { sys.dereg_fd(fd1) }; // table entry still keyed by integer

        // Case 2: fd number reused by another file (inode mismatch) -> -EPERM.
        let path2 = unique_temp_path("reuse-a");
        let file2 = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path2)
            .unwrap();
        let path3 = unique_temp_path("reuse-b");
        std::fs::write(&path3, b"other inode").unwrap();
        let file3 = std::fs::File::open(&path3).unwrap();
        let fd2 = file2.as_raw_fd();
        unsafe { sys.reg_fd(fd2, 0) }.unwrap();
        let slot2 = unsafe { sys.prep_io(&ior, &iov, false, base, fd2, 0, 8, 2) }.unwrap();
        assert!((0..4).contains(&slot2));
        // Replace fd2's file description with file3's inode atomically.
        // SAFETY: both fds are valid; dup2 closes the old target description.
        let rc = unsafe { libc::dup2(file3.as_raw_fd(), fd2) };
        assert!(rc >= 0);
        unsafe { sys.submit_ios(&ior) }.unwrap();
        let n = unsafe { sys.wait_for_ios(&ior, &mut cqes, 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, -(libc::EPERM as i64));
        unsafe { sys.dereg_fd(fd2) };
        drop(file2); // closes fd2, which currently aliases file3's inode
        drop(file3);
        unsafe { sys.ior_destroy(&mut ior) };
        unsafe { sys.iov_destroy(&mut iov) };
        let _ = std::fs::remove_file(path1);
        let _ = std::fs::remove_file(path2);
        let _ = std::fs::remove_file(path3);
    }

    #[test]
    fn mock_short_write_ior_flags_and_ior_size() {
        let faults = Arc::new(MockFaultConfig::new());
        let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
        let sys = NormalizedUsrBio::new(raw);
        let mount = CString::new("/mock/3fs").unwrap();

        // ior_size matches the documented 64-bit formula.
        assert_eq!(sys.ior_size(1024), 102_544);
        assert_eq!(sys.ior_size(0), 4_240);
        assert_eq!(default_ior_size(1024), 102_544);

        // recorded_ior_flags records every created ring in order.
        sys.raw().clear_recorded_ior_flags();
        let mut ior_read = Hf3fsIor::zeroed();
        unsafe {
            sys.ior_create4(
                &mut ior_read,
                &mount,
                4,
                true,
                0,
                0,
                -1,
                HF3FS_IOR_STRICT_BATCH | HF3FS_IOR_FORBID_READ_HOLES,
            )
        }
        .unwrap();
        let mut ior_write = Hf3fsIor::zeroed();
        unsafe {
            sys.ior_create4(
                &mut ior_write,
                &mount,
                4,
                false,
                0,
                0,
                -1,
                HF3FS_IOR_STRICT_BATCH,
            )
        }
        .unwrap();
        assert_eq!(
            sys.raw().recorded_ior_flags(),
            vec![
                (true, HF3FS_IOR_STRICT_BATCH | HF3FS_IOR_FORBID_READ_HOLES),
                (false, HF3FS_IOR_STRICT_BATCH),
            ]
        );
        sys.raw().clear_recorded_ior_flags();
        assert!(sys.raw().recorded_ior_flags().is_empty());

        // short_write clamps the number of bytes pwritten.
        let path = unique_temp_path("short-write");
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let fd = file.as_raw_fd();
        unsafe { sys.reg_fd(fd, 0) }.unwrap();
        let mut iov = Hf3fsIov::zeroed();
        unsafe { sys.iov_create(&mut iov, &mount, 4096, 0, -1) }.unwrap();
        let base = iov.base;
        let payload = [0xABu8; 16];
        unsafe { std::ptr::copy_nonoverlapping(payload.as_ptr(), base, payload.len()) };
        faults.set_short_write_max_bytes(Some(4));
        let slot = unsafe { sys.prep_io(&ior_write, &iov, false, base, fd, 0, 16, 9) }.unwrap();
        assert!((0..4).contains(&slot));
        unsafe { sys.submit_ios(&ior_write) }.unwrap();
        let mut cqes = [Hf3fsCqe::zeroed(); 1];
        let deadline = current_realtime_plus(Duration::from_secs(5));
        let n = unsafe { sys.wait_for_ios(&ior_write, &mut cqes, 1, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, 4);
        assert_eq!(std::fs::read(&path).unwrap(), &[0xABu8; 4]);
        faults.set_short_write_max_bytes(None);

        unsafe { sys.dereg_fd(fd) };
        unsafe { sys.ior_destroy(&mut ior_read) };
        unsafe { sys.ior_destroy(&mut ior_write) };
        unsafe { sys.iov_destroy(&mut iov) };
        drop(file);
        let _ = std::fs::remove_file(path);
    }

    fn current_realtime_plus(dur: Duration) -> libc::timespec {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut ts) };
        let total_ns =
            ts.tv_sec as i128 * 1_000_000_000 + ts.tv_nsec as i128 + dur.as_nanos() as i128;
        libc::timespec {
            tv_sec: (total_ns / 1_000_000_000) as libc::time_t,
            tv_nsec: (total_ns % 1_000_000_000) as libc::c_long,
        }
    }
}

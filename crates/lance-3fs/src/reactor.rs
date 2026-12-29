// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Multi-in-flight USRBIO reactor: sharded ring submitters, reaper threads,
//! DMA-UAF-safe in-flight slab and the lazy shard pool.

use std::cell::UnsafeCell;
use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString};
use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hf3fs_usrbio_sys::{
    HF3FS_IOR_STRICT_BATCH, Hf3fsCqe, Hf3fsIor, SysError, ThreeFsAbiGeneration, UsrBioSys,
};
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::config::{ShmBudgetCheck, ThreeFsConfig, warn_shm_once};
use crate::error::ThreeFsError;
use crate::fd_cache::{RegisteredFdCache, RegisteredFile};
use crate::fork_guard::PidGuard;
use crate::iov_pool::{
    AlignedHeapBytes, IovPageArena, IovSliceLease, ReadAllocPlan, TransientChunkPlan,
    TransientSliceLease,
};

// ---------------------------------------------------------------------------
// Public diagnostics / submit types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardStatsSnapshot {
    pub zc_reads: usize,
    pub transient_reads: usize,
    pub stripe_reads: usize,
    pub prep_failures: usize,
    pub submit_failures: usize,
    pub reaped_abandoned_ios: usize,
    pub spurious_cqe_count: usize,
    pub stalled_warnings: usize,
    pub reaper_errors: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardDiagnostics {
    pub shard_id: usize,
    pub available_ring_permits: usize,
    pub allocated_zc_pages: u32,
    pub allocated_transient_pages: u32,
    pub reaper_dead: bool,
    pub stats: ShardStatsSnapshot,
}

#[derive(Default)]
struct ShardStatsInner {
    zc_reads: AtomicUsize,
    transient_reads: AtomicUsize,
    stripe_reads: AtomicUsize,
    prep_failures: AtomicUsize,
    submit_failures: AtomicUsize,
    reaped_abandoned_ios: AtomicUsize,
    spurious_cqe_count: AtomicUsize,
    stalled_warnings: AtomicUsize,
    reaper_errors: AtomicUsize,
}

impl ShardStatsInner {
    fn snapshot(&self) -> ShardStatsSnapshot {
        ShardStatsSnapshot {
            zc_reads: self.zc_reads.load(Ordering::Relaxed),
            transient_reads: self.transient_reads.load(Ordering::Relaxed),
            stripe_reads: self.stripe_reads.load(Ordering::Relaxed),
            prep_failures: self.prep_failures.load(Ordering::Relaxed),
            submit_failures: self.submit_failures.load(Ordering::Relaxed),
            reaped_abandoned_ios: self.reaped_abandoned_ios.load(Ordering::Relaxed),
            spurious_cqe_count: self.spurious_cqe_count.load(Ordering::Relaxed),
            stalled_warnings: self.stalled_warnings.load(Ordering::Relaxed),
            reaper_errors: self.reaper_errors.load(Ordering::Relaxed),
        }
    }
}

pub(crate) enum DmaTargetBuffer {
    ZeroCopy(IovSliceLease),
    TransientSingle(TransientSliceLease),
    TransientStripe {
        lease: TransientSliceLease,
        dest: Arc<SharedStripeBuffer>,
        dest_offset: usize,
    },
}

pub(crate) enum CompletedIo {
    ZeroCopy(Bytes),
    TransientBytes(Bytes),
    StripeDone,
}

pub(crate) struct SubmitOp {
    pub file: Arc<RegisteredFile>,
    pub file_offset: u64,
    pub expected_len: usize,
    pub buffer: DmaTargetBuffer,
}

pub(crate) struct SharedStripeBuffer {
    inner: Mutex<AlignedHeapBytes>,
}

impl SharedStripeBuffer {
    fn new_zeroed(total_len: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(AlignedHeapBytes::new_zeroed(total_len)),
        })
    }

    fn write_at(&self, offset: usize, src: &[u8]) {
        self.inner.lock().write_at(offset, src);
    }

    fn into_bytes(self) -> Bytes {
        self.inner.into_inner().into_bytes()
    }
}

struct InFlightEntry {
    token_id: u64,
    expected_len: usize,
    file_offset: u64,
    file: Arc<RegisteredFile>,
    buffer: DmaTargetBuffer,
    ring_permit: OwnedSemaphorePermit,
    submitted_at: Instant,
    warned_stalled: bool,
    abandoned: bool,
    tx: Option<oneshot::Sender<Result<CompletedIo, ThreeFsError>>>,
}

struct InFlightSlab {
    next_token: u64,
    entries: HashMap<u64, InFlightEntry>,
}

impl InFlightSlab {
    fn new(capacity: usize) -> Self {
        Self {
            next_token: 1,
            entries: HashMap::with_capacity(capacity),
        }
    }

    fn alloc_token(&mut self) -> u64 {
        let token = self.next_token;
        self.next_token = self.next_token.wrapping_add(1);
        if self.next_token == 0 {
            self.next_token = 1;
        }
        token
    }
}

// ---------------------------------------------------------------------------
// UsrBioShard / ShardCore
// ---------------------------------------------------------------------------

struct ShardCore {
    shard_id: usize,
    sys: Arc<dyn UsrBioSys>,
    arena: Arc<IovPageArena>,
    ior: UnsafeCell<Hf3fsIor>,
    submit_lock: Mutex<()>,
    ring_slot_semaphore: Arc<Semaphore>,
    slab: Mutex<InFlightSlab>,
    shutdown: AtomicBool,
    reaper_dead: AtomicBool,
    resubmit_needed: AtomicBool,
    quarantined: Mutex<Vec<InFlightEntry>>,
    ior_entries: u32,
    max_batched_ranges: usize,
    reaper_poll_ms: u64,
    io_hang_warn_ms: u64,
    shutdown_drain_timeout_ms: u64,
    reaper_ready: AtomicBool,
    stats: ShardStatsInner,
}

// SAFETY: `ior` is initialized before the Arc is shared and never moved. The
// reaper/submitter only pass a `*const Hf3fsIor` to USRBIO calls; mutation for
// `ior_destroy` happens exclusively in `UsrBioShard::drop` on the owner process
// after joining the reaper (and no other `Arc<UsrBioShard>` exists).
unsafe impl Send for ShardCore {}
unsafe impl Sync for ShardCore {}

impl ShardCore {
    fn ior_ptr(&self) -> *const Hf3fsIor {
        self.ior.get().cast_const()
    }

    /// # Safety
    /// Only call from `UsrBioShard::drop` after the reaper thread has stopped
    /// (or failed and was joined) and while holding the last `UsrBioShard`.
    unsafe fn ior_mut_ptr(&self) -> *mut Hf3fsIor {
        self.ior.get()
    }

    fn in_flight_count(&self) -> usize {
        self.slab.lock().entries.len()
    }

    fn is_dead(&self) -> bool {
        self.reaper_dead.load(Ordering::SeqCst)
    }

    fn check_stalled_requests(&self, threshold_ms: u64) {
        let threshold = Duration::from_millis(threshold_ms);
        let mut warned = 0usize;
        {
            let mut slab = self.slab.lock();
            for entry in slab.entries.values_mut() {
                if !entry.warned_stalled && entry.submitted_at.elapsed() >= threshold {
                    entry.warned_stalled = true;
                    warned += 1;
                }
            }
        }
        if warned > 0 {
            self.stats
                .stalled_warnings
                .fetch_add(warned, Ordering::Relaxed);
            log::warn!(
                "lance-3fs shard {}: {warned} in-flight I/O(s) stalled > {threshold_ms} ms",
                self.shard_id
            );
        }
    }
}

enum ShutdownOutcome {
    Drained,
    ReaperError,
}

pub(crate) struct UsrBioShard {
    pid_guard: PidGuard,
    core: Arc<ShardCore>,
    reaper: Option<std::thread::JoinHandle<()>>,
    shutdown_done_rx: Mutex<Option<Receiver<ShutdownOutcome>>>,
    use_zero_copy: bool,
}

fn map_shm_err(shard_id: usize, iov_bytes: usize, err: ThreeFsError) -> ThreeFsError {
    match err {
        ThreeFsError::Sys(SysError::Errno(code))
            if code == libc::ENOSPC || code == libc::ENOMEM || code == libc::EIO =>
        {
            ThreeFsError::ShmExhausted {
                shard_id,
                iov_bytes,
                source: SysError::Errno(code),
            }
        }
        other => other,
    }
}

impl UsrBioShard {
    fn create(
        config: &ThreeFsConfig,
        sys: Arc<dyn UsrBioSys>,
        mount_point: &CStr,
        shard_id: usize,
    ) -> Result<Arc<Self>, ThreeFsError> {
        let arena = IovPageArena::create(
            Arc::clone(&sys),
            mount_point,
            config.iov_bytes,
            config.numa_node,
        )
        .map_err(|e| map_shm_err(shard_id, config.iov_bytes, e))?;

        let mut ior = Hf3fsIor::zeroed();
        let ior_flags = if config.strict_batch {
            if sys.abi_generation() == ThreeFsAbiGeneration::Vnext {
                HF3FS_IOR_STRICT_BATCH
            } else {
                static STRICT_BATCH_MAIN_LOGGED: AtomicBool = AtomicBool::new(false);
                if !STRICT_BATCH_MAIN_LOGGED.swap(true, Ordering::Relaxed) {
                    log::info!(
                        "lance-3fs: threefs_strict_batch=true ignored for main ABI library (HF3FS_IOR_STRICT_BATCH requires vnext)"
                    );
                }
                0
            }
        } else {
            0
        };
        // SAFETY: `ior` is a valid zeroed output struct; mount_point is NUL terminated.
        if let Err(e) = unsafe {
            sys.ior_create4(
                &mut ior,
                mount_point,
                config.ior_entries as i32,
                true,
                0,
                0,
                config.numa_node,
                ior_flags,
            )
        } {
            drop(arena);
            return Err(map_shm_err(
                shard_id,
                config.iov_bytes,
                ThreeFsError::Sys(e),
            ));
        }

        let core = Arc::new(ShardCore {
            shard_id,
            sys: Arc::clone(&sys),
            arena,
            ior: UnsafeCell::new(ior),
            submit_lock: Mutex::new(()),
            ring_slot_semaphore: Arc::new(Semaphore::new(config.ior_entries as usize)),
            slab: Mutex::new(InFlightSlab::new(config.ior_entries as usize)),
            shutdown: AtomicBool::new(false),
            reaper_dead: AtomicBool::new(false),
            resubmit_needed: AtomicBool::new(false),
            quarantined: Mutex::new(Vec::new()),
            ior_entries: config.ior_entries,
            max_batched_ranges: config.max_batched_ranges,
            reaper_poll_ms: config.reaper_poll_ms,
            io_hang_warn_ms: config.io_hang_warn_ms,
            shutdown_drain_timeout_ms: config.shutdown_drain_timeout_ms,
            reaper_ready: AtomicBool::new(false),
            stats: ShardStatsInner::default(),
        });

        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<ShutdownOutcome>(1);
        let thread_core = Arc::clone(&core);
        let handle = std::thread::Builder::new()
            .name(format!("lance-3fs-reaper-{shard_id}"))
            .spawn(move || reaper_main(thread_core, done_tx))
            .map_err(|e| {
                // SAFETY: no reaper thread started and we own the only Arc.
                unsafe { core.sys.ior_destroy(core.ior_mut_ptr()) };
                ThreeFsError::ThreadSpawn {
                    shard_id,
                    source: e,
                }
            })?;

        Ok(Arc::new(Self {
            pid_guard: PidGuard::new(),
            core,
            reaper: Some(handle),
            shutdown_done_rx: Mutex::new(Some(done_rx)),
            use_zero_copy: config.zero_copy,
        }))
    }

    pub(crate) fn arena(&self) -> &Arc<IovPageArena> {
        &self.core.arena
    }

    #[allow(dead_code)]
    pub fn stats(&self) -> ShardStatsSnapshot {
        self.core.stats.snapshot()
    }

    pub(crate) fn is_reaper_ready(&self) -> bool {
        self.core.reaper_ready.load(Ordering::Acquire)
    }

    pub fn diagnostics(&self) -> ShardDiagnostics {
        let core = &self.core;
        ShardDiagnostics {
            shard_id: core.shard_id,
            available_ring_permits: core.ring_slot_semaphore.available_permits(),
            allocated_zc_pages: core.arena.allocated_zc_pages(),
            allocated_transient_pages: core.arena.allocated_transient_pages(),
            reaper_dead: core.is_dead(),
            stats: core.stats.snapshot(),
        }
    }

    fn mark_abandoned(&self, token_id: u64) {
        let mut slab = self.core.slab.lock();
        if let Some(entry) = slab.entries.get_mut(&token_id) {
            entry.abandoned = true;
            entry.tx = None;
        }
    }

    /// Cancel-safe batch submit: the only await point is acquiring ring
    /// permits before any `prep_io`; after permits are acquired the entire
    /// prep/submit sequence is synchronous.
    pub async fn submit_batch(
        self: &Arc<Self>,
        ops: Vec<SubmitOp>,
    ) -> Result<Vec<IoTicketGuard>, ThreeFsError> {
        self.pid_guard.check_in_owner_process()?;
        let core = &self.core;
        let shard_id = core.shard_id;
        if core.shutdown.load(Ordering::SeqCst) {
            return Err(ThreeFsError::ShuttingDown { shard_id });
        }
        if core.is_dead() {
            return Err(ThreeFsError::ReaperExited {
                shard_id,
                token_id: None,
            });
        }
        let k = ops.len();
        if k == 0 {
            return Ok(Vec::new());
        }
        let limit = (core.ior_entries as usize).min(core.max_batched_ranges);
        if k > limit {
            return Err(ThreeFsError::BatchTooLarge {
                requested: k,
                max: limit,
            });
        }
        let mut permits = core
            .ring_slot_semaphore
            .clone()
            .acquire_many_owned(k as u32)
            .await
            .map_err(|_| {
                if core.is_dead() {
                    ThreeFsError::ReaperExited {
                        shard_id,
                        token_id: None,
                    }
                } else {
                    ThreeFsError::ShuttingDown { shard_id }
                }
            })?;
        if core.shutdown.load(Ordering::SeqCst) {
            return Err(ThreeFsError::ShuttingDown { shard_id });
        }
        if core.is_dead() {
            return Err(ThreeFsError::ReaperExited {
                shard_id,
                token_id: None,
            });
        }
        let mut per_permits: Vec<Option<OwnedSemaphorePermit>> = Vec::with_capacity(k);
        for _ in 0..k {
            per_permits.push(Some(permits.split(1).expect("acquired exactly k permits")));
        }
        drop(permits);

        let submit_guard = core.submit_lock.lock();
        if core.shutdown.load(Ordering::SeqCst) {
            return Err(ThreeFsError::ShuttingDown { shard_id });
        }
        if core.is_dead() {
            return Err(ThreeFsError::ReaperExited {
                shard_id,
                token_id: None,
            });
        }

        let mut ops: Vec<Option<SubmitOp>> = ops.into_iter().map(Some).collect();
        let mut tokens: Vec<u64> = Vec::with_capacity(k);
        let mut receivers: Vec<Option<oneshot::Receiver<Result<CompletedIo, ThreeFsError>>>> =
            Vec::with_capacity(k);

        for i in 0..k {
            let op = ops[i].take().expect("op present");
            let permit = per_permits[i].take().expect("permit present");
            let SubmitOp {
                file,
                file_offset,
                expected_len,
                buffer,
            } = op;
            let ptr = match &buffer {
                DmaTargetBuffer::ZeroCopy(l) => l.as_ptr() as *mut u8,
                DmaTargetBuffer::TransientSingle(l) => l.as_ptr() as *mut u8,
                DmaTargetBuffer::TransientStripe { lease, .. } => lease.as_ptr() as *mut u8,
            };
            let (tx, rx) = oneshot::channel();
            let mut slab = core.slab.lock();
            let token = slab.alloc_token();
            let entry = InFlightEntry {
                token_id: token,
                expected_len,
                file_offset,
                file: Arc::clone(&file),
                buffer,
                ring_permit: permit,
                submitted_at: Instant::now(),
                warned_stalled: false,
                abandoned: false,
                tx: Some(tx),
            };
            slab.entries.insert(token, entry);
            let res = unsafe {
                core.sys.prep_io(
                    core.ior_ptr(),
                    core.arena.raw_iov(),
                    true,
                    ptr,
                    file.raw_fd(),
                    file_offset as usize,
                    expected_len as u64,
                    token as usize,
                )
            };
            match res {
                Ok(_slot_idx) => {
                    drop(slab);
                    tokens.push(token);
                    receivers.push(Some(rx));
                }
                Err(sys_err) => {
                    let removed = slab.entries.remove(&token).expect("just inserted");
                    drop(slab);
                    drop(removed);
                    drop(rx);
                    drop(file);
                    // Mark previously prepped entries abandoned; tolerate ones
                    // already consumed by FUSE / removed by the reaper.
                    {
                        let mut slab = core.slab.lock();
                        for &t in &tokens {
                            if let Some(e) = slab.entries.get_mut(&t) {
                                e.abandoned = true;
                                e.tx = None;
                            }
                        }
                    }
                    if !tokens.is_empty() {
                        let submit_res = unsafe { core.sys.submit_ios(core.ior_ptr()) };
                        if let Err(e) = submit_res {
                            core.resubmit_needed.store(true, Ordering::SeqCst);
                            log::warn!(
                                "lance-3fs shard {shard_id}: submit_ios after partial prep failure failed: {e}"
                            );
                        }
                    }
                    core.stats.prep_failures.fetch_add(1, Ordering::Relaxed);
                    drop(submit_guard);
                    return Err(ThreeFsError::Sys(sys_err));
                }
            }
        }

        let submit_res = unsafe { core.sys.submit_ios(core.ior_ptr()) };
        match submit_res {
            Ok(()) => {
                drop(submit_guard);
                let mut guards = Vec::with_capacity(k);
                for (token, rx) in tokens
                    .into_iter()
                    .zip(receivers.into_iter().map(|r| r.expect("receiver")))
                {
                    guards.push(IoTicketGuard {
                        shard: Arc::clone(self),
                        token_id: token,
                        rx: Some(rx),
                        completed: false,
                    });
                }
                Ok(guards)
            }
            Err(sys_err) => {
                core.stats.submit_failures.fetch_add(1, Ordering::Relaxed);
                {
                    let mut slab = core.slab.lock();
                    for &t in &tokens {
                        if let Some(e) = slab.entries.get_mut(&t) {
                            e.abandoned = true;
                            e.tx = None;
                        }
                    }
                }
                core.resubmit_needed.store(true, Ordering::SeqCst);
                log::warn!(
                    "lance-3fs shard {shard_id}: submit_ios failed ({sys_err}); resubmit scheduled"
                );
                drop(submit_guard);
                Err(ThreeFsError::Sys(sys_err))
            }
        }
    }
}

impl Drop for UsrBioShard {
    fn drop(&mut self) {
        if !self.pid_guard.is_owner_process() {
            // Fork child: no reaper thread exists here; never wait or call 3FS destroy.
            return;
        }
        self.core.shutdown.store(true, Ordering::SeqCst);
        let wait_ms = if self.core.in_flight_count() == 0 {
            self.core
                .shutdown_drain_timeout_ms
                .max(self.core.reaper_poll_ms.saturating_add(200))
        } else {
            self.core.shutdown_drain_timeout_ms
        };
        let rx = self.shutdown_done_rx.get_mut().take();
        let outcome = match rx {
            Some(rx) => rx.recv_timeout(Duration::from_millis(wait_ms)),
            None => Err(RecvTimeoutError::Disconnected),
        };
        match outcome {
            Ok(ShutdownOutcome::Drained) => {
                if let Some(h) = self.reaper.take() {
                    let _ = h.join();
                }
                // SAFETY: reaper exited with in_flight == 0 and we hold the last shard Arc.
                unsafe { self.core.sys.ior_destroy(self.core.ior_mut_ptr()) };
            }
            Ok(ShutdownOutcome::ReaperError) => {
                if let Some(h) = self.reaper.take() {
                    let _ = h.join();
                }
                log::error!(
                    "lance-3fs shard {} dropped after reaper error; leaking core",
                    self.core.shard_id
                );
                std::mem::forget(Arc::clone(&self.core));
            }
            Err(_) => {
                log::warn!(
                    "lance-3fs shard {} shutdown drain timed out after {} ms; detaching reaper and leaking core",
                    self.core.shard_id,
                    self.core.shutdown_drain_timeout_ms
                );
                let _ = self.reaper.take();
                std::mem::forget(Arc::clone(&self.core));
            }
        }
    }
}

pub(crate) struct IoTicketGuard {
    shard: Arc<UsrBioShard>,
    token_id: u64,
    rx: Option<oneshot::Receiver<Result<CompletedIo, ThreeFsError>>>,
    completed: bool,
}

impl IoTicketGuard {
    pub async fn wait(mut self) -> Result<CompletedIo, ThreeFsError> {
        let rx = self.rx.take().expect("ticket awaited once");
        match rx.await {
            Ok(res) => {
                self.completed = true;
                res
            }
            Err(_) => {
                self.completed = true;
                Err(ThreeFsError::ReaperExited {
                    shard_id: self.shard.core.shard_id,
                    token_id: Some(self.token_id),
                })
            }
        }
    }
}

impl Drop for IoTicketGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.shard.mark_abandoned(self.token_id);
        }
    }
}

// ---------------------------------------------------------------------------
// Reaper thread
// ---------------------------------------------------------------------------

fn realtime_deadline_after(dur: Duration) -> libc::timespec {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes into ts.
    unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut ts) };
    let total_ns =
        (ts.tv_sec as i128) * 1_000_000_000 + ts.tv_nsec as i128 + dur.as_nanos() as i128;
    libc::timespec {
        tv_sec: (total_ns / 1_000_000_000) as libc::time_t,
        tv_nsec: (total_ns % 1_000_000_000) as libc::c_long,
    }
}

fn errno_from_cqe(result: i64) -> i32 {
    if result == i64::MIN {
        return libc::EIO;
    }
    let errno = -result;
    if errno > i32::MAX as i64 {
        libc::EIO
    } else {
        errno as i32
    }
}

fn process_cqes(core: &Arc<ShardCore>, cqes: &[Hf3fsCqe]) {
    for cqe in cqes {
        let token_id = cqe.userdata as u64;
        let entry = {
            let mut slab = core.slab.lock();
            slab.entries.remove(&token_id)
        };
        let Some(entry) = entry else {
            core.stats
                .spurious_cqe_count
                .fetch_add(1, Ordering::Relaxed);
            log::warn!(
                "lance-3fs shard {}: spurious CQE for token {}",
                core.shard_id,
                token_id
            );
            continue;
        };
        let InFlightEntry {
            expected_len,
            file_offset,
            file,
            buffer,
            ring_permit,
            abandoned,
            tx,
            ..
        } = entry;

        if abandoned || tx.is_none() {
            core.stats
                .reaped_abandoned_ios
                .fetch_add(1, Ordering::Relaxed);
            drop(buffer);
            drop(file);
            drop(ring_permit);
            continue;
        }
        let tx = tx.expect("checked some");
        let verdict = classify_cqe_meta(cqe.result, expected_len, file_offset, &file);
        match verdict {
            Err(err) => {
                drop(buffer);
                drop(file);
                drop(ring_permit);
                let _ = tx.send(Err(err));
            }
            Ok(()) => {
                let outcome = match buffer {
                    DmaTargetBuffer::ZeroCopy(lease) => {
                        Ok(CompletedIo::ZeroCopy(Bytes::from_owner(lease)))
                    }
                    DmaTargetBuffer::TransientSingle(lease) => {
                        Ok(CompletedIo::TransientBytes(lease.into_bytes_copy()))
                    }
                    DmaTargetBuffer::TransientStripe {
                        lease,
                        dest,
                        dest_offset,
                    } => {
                        dest.write_at(dest_offset, lease.as_slice());
                        drop(lease);
                        drop(dest);
                        Ok(CompletedIo::StripeDone)
                    }
                };
                drop(file);
                drop(ring_permit);
                let _ = tx.send(outcome);
            }
        }
    }
}

fn classify_cqe_meta(
    result: i64,
    expected_len: usize,
    file_offset: u64,
    file: &RegisteredFile,
) -> Result<(), ThreeFsError> {
    if result < 0 {
        return Err(ThreeFsError::Sys(SysError::Errno(errno_from_cqe(result))));
    }
    if (result as usize) < expected_len {
        return Err(ThreeFsError::UnexpectedEof {
            path: file.path().to_path_buf(),
            offset: file_offset,
            expected: expected_len,
            actual: result as usize,
            file_size: file.size(),
        });
    }
    Ok(())
}

fn fail_reaper(core: &Arc<ShardCore>, err: SysError) {
    core.reaper_dead.store(true, Ordering::SeqCst);
    core.ring_slot_semaphore.close();
    core.stats.reaper_errors.fetch_add(1, Ordering::Relaxed);
    log::error!(
        "lance-3fs shard {}: reaper wait_for_ios fatal error: {err}",
        core.shard_id
    );
    {
        let _submit = core.submit_lock.lock();
        let drained: Vec<InFlightEntry> = {
            let mut slab = core.slab.lock();
            slab.entries.drain().map(|(_, e)| e).collect()
        };
        for mut entry in drained {
            if let Some(tx) = entry.tx.take() {
                let _ = tx.send(Err(ThreeFsError::ReaperExited {
                    shard_id: core.shard_id,
                    token_id: Some(entry.token_id),
                }));
            }
            // Quarantine keeps DmaTargetBuffer/ring_permit/RegisteredFile alive.
            core.quarantined.lock().push(entry);
        }
    }
}

fn reaper_main(core: Arc<ShardCore>, done_tx: SyncSender<ShutdownOutcome>) {
    let mut cqe_buf = [Hf3fsCqe::zeroed(); 256];
    let mut first_wait = true;
    let outcome = 'outer: loop {
        if core.shutdown.load(Ordering::SeqCst) && core.in_flight_count() == 0 {
            break 'outer ShutdownOutcome::Drained;
        }
        if core.resubmit_needed.swap(false, Ordering::SeqCst) {
            if let Some(_g) = core.submit_lock.try_lock() {
                if let Err(e) = unsafe { core.sys.submit_ios(core.ior_ptr()) } {
                    core.resubmit_needed.store(true, Ordering::SeqCst);
                    log::warn!(
                        "lance-3fs shard {}: resubmit_ios failed: {e}",
                        core.shard_id
                    );
                }
            } else {
                core.resubmit_needed.store(true, Ordering::SeqCst);
            }
        }
        let deadline = realtime_deadline_after(Duration::from_millis(core.reaper_poll_ms));
        let wait_res = unsafe {
            core.sys
                .wait_for_ios(core.ior_ptr(), &mut cqe_buf, 1, Some(&deadline))
        };
        if first_wait {
            first_wait = false;
            core.reaper_ready.store(true, Ordering::Release);
        }
        match wait_res {
            Ok(0) => {
                core.check_stalled_requests(core.io_hang_warn_ms);
            }
            Ok(n) => {
                process_cqes(&core, &cqe_buf[..n]);
                loop {
                    let res =
                        unsafe { core.sys.wait_for_ios(core.ior_ptr(), &mut cqe_buf, 0, None) };
                    match res {
                        Ok(0) => break,
                        Ok(more) => process_cqes(&core, &cqe_buf[..more]),
                        Err(e) => {
                            fail_reaper(&core, e);
                            break 'outer ShutdownOutcome::ReaperError;
                        }
                    }
                }
            }
            Err(e) => {
                fail_reaper(&core, e);
                break 'outer ShutdownOutcome::ReaperError;
            }
        }
    };
    let _ = done_tx.send(outcome);
}

// ---------------------------------------------------------------------------
// UsrBioReactorPool
// ---------------------------------------------------------------------------

pub struct UsrBioReactorPool {
    config: ThreeFsConfig,
    mount_point: CString,
    sys: Arc<dyn UsrBioSys>,
    shards: Vec<Mutex<Option<Arc<UsrBioShard>>>>,
    fd_cache: Arc<RegisteredFdCache>,
    rr_cursor: AtomicUsize,
    pid_guard: PidGuard,
}

impl std::fmt::Debug for UsrBioReactorPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsrBioReactorPool")
            .field("config", &self.config)
            .field("shards", &self.shards.len())
            .finish_non_exhaustive()
    }
}

impl Drop for UsrBioReactorPool {
    fn drop(&mut self) {
        if self.pid_guard.is_owner_process() {
            for slot in &self.shards {
                if let Some(shard) = slot.lock().as_ref() {
                    shard.core.shutdown.store(true, Ordering::SeqCst);
                }
            }
        }
    }
}

/// Returns true when the mount advertises vnext `fd-reg` (memfd) buffers and
/// the caller has not disabled it via `HF3FS_USRBIO_FD_REG=0`. `features` is a
/// `/3fs-virt/iovs/features` symlink whose target (or file content) is `fd-reg`
/// or `none`.
fn mount_supports_fd_reg(mount_point: &CString) -> bool {
    let mount_path = Path::new(std::ffi::OsStr::from_bytes(mount_point.as_bytes()));
    let features_path = mount_path.join("3fs-virt/iovs/features");
    let advertises = std::fs::read_link(&features_path)
        .ok()
        .is_some_and(|target| target.to_string_lossy().contains("fd-reg"))
        || std::fs::read_to_string(&features_path)
            .ok()
            .is_some_and(|content| content.contains("fd-reg"));
    if !advertises {
        return false;
    }
    !matches!(std::env::var("HF3FS_USRBIO_FD_REG"), Ok(v) if v == "0")
}

impl UsrBioReactorPool {
    pub fn new(
        config: ThreeFsConfig,
        sys: Arc<dyn UsrBioSys>,
        mount_point: CString,
    ) -> Result<Arc<Self>, ThreeFsError> {
        config.validate()?;
        if mount_supports_fd_reg(&mount_point) {
            log::debug!(
                "lance-3fs: mount advertises fd-reg buffers; skipping /dev/shm budget check"
            );
        } else {
            match config.check_dev_shm_soft_budget() {
                ShmBudgetCheck::Insufficient {
                    required_bytes,
                    avail_bytes,
                } if !config.fallback_pread_on_shm_exhausted => {
                    return Err(ThreeFsError::ShmBudgetInsufficient {
                        required_bytes,
                        avail_bytes,
                    });
                }
                check => warn_shm_once(&check),
            }
        }
        let pid_guard = PidGuard::new();
        let fd_cache = RegisteredFdCache::new(Arc::clone(&sys), config.max_cached_fds)?;
        let shards = (0..config.shards).map(|_| Mutex::new(None)).collect();
        Ok(Arc::new(Self {
            config,
            mount_point,
            sys,
            shards,
            fd_cache,
            rr_cursor: AtomicUsize::new(0),
            pid_guard,
        }))
    }

    pub fn check_owner_process(&self) -> Result<(), ThreeFsError> {
        self.pid_guard.check_in_owner_process()
    }

    pub fn diagnostics(&self) -> Vec<Option<ShardDiagnostics>> {
        self.shards
            .iter()
            .map(|slot| slot.lock().as_ref().map(|shard| shard.diagnostics()))
            .collect()
    }

    pub async fn prewarm_file(
        &self,
        path: &Path,
        known_size: Option<u64>,
    ) -> Result<Arc<RegisteredFile>, ThreeFsError> {
        self.check_owner_process()?;
        self.fd_cache.get_or_open(path, known_size).await
    }

    pub fn arena_zc_address_ranges(&self) -> Vec<Range<usize>> {
        self.shards
            .iter()
            .filter_map(|slot| {
                slot.lock().as_ref().map(|shard| {
                    let base = shard.arena().raw_iov().base as usize;
                    base..base + shard.arena().zc_bytes()
                })
            })
            .collect()
    }

    pub fn invalidate_file(&self, path: &Path) -> Option<Arc<RegisteredFile>> {
        self.fd_cache.invalidate(path)
    }

    /// Eagerly create all configured shards (shm iov + ior + eRDMA MR
    /// registration) outside a timed benchmark window.
    pub fn prewarm_shards(&self) -> Result<usize, ThreeFsError> {
        self.check_owner_process()?;
        for idx in 0..self.shards.len() {
            self.get_or_create_shard(idx)?;
        }
        // Reaper threads initialize their USRBIO wait state asynchronously.
        // Wait until every reaper has completed one wait cycle so its first
        // read latency is not charged to a benchmark's timed window.
        let wait_ms = self.config.reaper_poll_ms.saturating_add(1000);
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
        loop {
            let all_ready = self.shards.iter().all(|slot| {
                slot.lock()
                    .as_ref()
                    .is_some_and(|shard| shard.is_reaper_ready())
            });
            if all_ready || std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        Ok(self.shards.len())
    }

    fn get_or_create_shard(&self, idx: usize) -> Result<Arc<UsrBioShard>, ThreeFsError> {
        let mut slot = self.shards[idx].lock();
        if let Some(shard) = slot.as_ref() {
            return Ok(Arc::clone(shard));
        }
        let shard = UsrBioShard::create(
            &self.config,
            Arc::clone(&self.sys),
            self.mount_point.as_c_str(),
            idx,
        )?;
        *slot = Some(Arc::clone(&shard));
        Ok(shard)
    }

    pub async fn read_ranges(
        self: &Arc<Self>,
        path: &Path,
        known_size: Option<u64>,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ThreeFsError> {
        self.check_owner_process()?;
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        for r in ranges {
            if r.start > r.end {
                return Err(ThreeFsError::InvalidRange {
                    path: path.to_path_buf(),
                    start: r.start,
                    end: r.end,
                });
            }
        }
        if !ranges.iter().any(|r| r.start < r.end) {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let reg_file = self.fd_cache.get_or_open(path, known_size).await?;
        let file_size = reg_file.size();
        for r in ranges {
            if r.start < r.end && r.end > file_size {
                return Err(ThreeFsError::RangeOutOfBounds {
                    path: path.to_path_buf(),
                    start: r.start,
                    end: r.end,
                    file_size,
                });
            }
        }

        let mut slots: Vec<Option<Bytes>> = vec![None; ranges.len()];
        for (i, r) in ranges.iter().enumerate() {
            if r.start == r.end {
                slots[i] = Some(Bytes::new());
            }
        }
        let non_empty: Vec<(usize, Range<u64>)> = ranges
            .iter()
            .enumerate()
            .filter(|(_, r)| r.start < r.end)
            .map(|(i, r)| (i, r.clone()))
            .collect();

        let max_count = (self.config.ior_entries as usize)
            .min(self.config.max_batched_ranges)
            .max(1);
        let max_bytes = self.config.max_batched_read_bytes;
        let mut batches: Vec<Vec<(usize, Range<u64>)>> = Vec::new();
        let mut cur: Vec<(usize, Range<u64>)> = Vec::new();
        let mut cur_bytes: u64 = 0;
        for (idx, r) in non_empty {
            let len = r.end - r.start;
            if !cur.is_empty()
                && (cur.len() >= max_count || cur_bytes.saturating_add(len) > max_bytes)
            {
                batches.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
            if len > max_bytes {
                batches.push(vec![(idx, r)]);
                continue;
            }
            cur.push((idx, r));
            cur_bytes = cur_bytes.saturating_add(len);
            if cur.len() >= max_count {
                batches.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
        }
        if !cur.is_empty() {
            batches.push(cur);
        }

        for batch in batches {
            let shard_idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % self.shards.len();
            let shard = match self.get_or_create_shard(shard_idx) {
                Ok(s) => s,
                Err(ThreeFsError::ShmExhausted { .. })
                    if self.config.fallback_pread_on_shm_exhausted =>
                {
                    static SHM_EXHAUSTED_FALLBACK_LOGGED: AtomicBool = AtomicBool::new(false);
                    if !SHM_EXHAUSTED_FALLBACK_LOGGED.swap(true, Ordering::Relaxed) {
                        log::warn!(
                            "lance-3fs: /dev/shm iov exhausted; falling back to pread for affected ranges (warned once)"
                        );
                    }
                    let batch_ranges: Vec<Range<u64>> =
                        batch.iter().map(|(_, r)| r.clone()).collect();
                    let bytes = pread_fallback_ranges(Arc::clone(&reg_file), batch_ranges).await?;
                    for ((idx, _), b) in batch.into_iter().zip(bytes) {
                        slots[idx] = Some(b);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            process_read_batch(&shard, &reg_file, &batch, &mut slots).await?;
        }

        slots
            .into_iter()
            .map(|slot| {
                slot.ok_or_else(|| ThreeFsError::Internal {
                    message: "missing range slot".into(),
                })
            })
            .collect()
    }
}

async fn process_read_batch(
    shard: &Arc<UsrBioShard>,
    reg_file: &Arc<RegisteredFile>,
    batch: &[(usize, Range<u64>)],
    slots: &mut [Option<Bytes>],
) -> Result<(), ThreeFsError> {
    let mut fast_ops: Vec<(usize, u64, usize, IovSliceLease)> = Vec::new();
    let mut transient_tasks: Vec<(usize, u64, TransientChunkPlan)> = Vec::new();
    for (orig_idx, r) in batch {
        let len = (r.end - r.start) as usize;
        // `zero_copy` is determined by the arena's configured mode through the
        // shard core config snapshot; use the arena's plan when enabled.
        if shard.use_zero_copy {
            match shard.arena().plan_or_alloc_read(len)? {
                ReadAllocPlan::Empty => {
                    return Err(ThreeFsError::Internal {
                        message: "non-zero range planned as empty".into(),
                    });
                }
                ReadAllocPlan::ZeroCopy(lease) => {
                    fast_ops.push((*orig_idx, r.start, len, lease));
                }
                ReadAllocPlan::TransientChunks(plan) => {
                    transient_tasks.push((*orig_idx, r.start, plan));
                }
            }
        } else {
            let plan = shard.arena().plan_transient_chunks(len);
            transient_tasks.push((*orig_idx, r.start, plan));
        }
    }

    if !fast_ops.is_empty() {
        let meta: Vec<(usize, u64, usize)> = fast_ops
            .iter()
            .map(|(i, off, len, _)| (*i, *off, *len))
            .collect();
        let ops: Vec<SubmitOp> = fast_ops
            .into_iter()
            .map(|(_, off, len, lease)| SubmitOp {
                file: Arc::clone(reg_file),
                file_offset: off,
                expected_len: len,
                buffer: DmaTargetBuffer::ZeroCopy(lease),
            })
            .collect();
        let guards = shard.submit_batch(ops).await?;
        for ((idx, _, _), guard) in meta.into_iter().zip(guards) {
            match guard.wait().await? {
                CompletedIo::ZeroCopy(bytes) => {
                    slots[idx] = Some(bytes);
                    shard.core.stats.zc_reads.fetch_add(1, Ordering::Relaxed);
                }
                _ => {
                    return Err(ThreeFsError::Internal {
                        message: "unexpected completion for zero-copy range".into(),
                    });
                }
            }
        }
    }

    for (idx, file_start, plan) in transient_tasks {
        if plan.num_chunks == 1 {
            let lease = shard.arena().alloc_transient(plan.total_len).await?;
            let op = SubmitOp {
                file: Arc::clone(reg_file),
                file_offset: file_start,
                expected_len: plan.total_len,
                buffer: DmaTargetBuffer::TransientSingle(lease),
            };
            let mut guards = shard.submit_batch(vec![op]).await?;
            let guard = guards.pop().expect("one ticket");
            match guard.wait().await? {
                CompletedIo::TransientBytes(bytes) => {
                    slots[idx] = Some(bytes);
                    shard
                        .core
                        .stats
                        .transient_reads
                        .fetch_add(1, Ordering::Relaxed);
                }
                _ => {
                    return Err(ThreeFsError::Internal {
                        message: "unexpected completion for transient single".into(),
                    });
                }
            }
        } else {
            let dest = SharedStripeBuffer::new_zeroed(plan.total_len);
            let mut chunks = plan.chunks();
            let mut next_chunk = chunks.next();
            let mut outstanding: VecDeque<(usize, IoTicketGuard)> = VecDeque::with_capacity(2);
            loop {
                while outstanding.len() < 2 {
                    let Some((chunk_off, chunk_len)) = next_chunk else {
                        break;
                    };
                    next_chunk = chunks.next();
                    let lease = shard.arena().alloc_transient(chunk_len).await?;
                    let op = SubmitOp {
                        file: Arc::clone(reg_file),
                        file_offset: file_start + chunk_off as u64,
                        expected_len: chunk_len,
                        buffer: DmaTargetBuffer::TransientStripe {
                            lease,
                            dest: Arc::clone(&dest),
                            dest_offset: chunk_off,
                        },
                    };
                    let mut guards = shard.submit_batch(vec![op]).await?;
                    outstanding.push_back((chunk_off, guards.pop().expect("one ticket")));
                }
                let Some((_done_off, guard)) = outstanding.pop_front() else {
                    break;
                };
                match guard.wait().await? {
                    CompletedIo::StripeDone => {}
                    _ => {
                        return Err(ThreeFsError::Internal {
                            message: "unexpected completion for transient stripe".into(),
                        });
                    }
                }
                if next_chunk.is_none() && outstanding.is_empty() {
                    break;
                }
            }
            debug_assert!(outstanding.is_empty());
            let shared = Arc::try_unwrap(dest).map_err(|_| ThreeFsError::Internal {
                message: "stripe destination still referenced".into(),
            })?;
            let bytes = shared.into_bytes();
            debug_assert_eq!(bytes.len(), plan.total_len);
            slots[idx] = Some(bytes);
            shard
                .core
                .stats
                .stripe_reads
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(())
}

async fn pread_fallback_ranges(
    reg_file: Arc<RegisteredFile>,
    ranges: Vec<Range<u64>>,
) -> Result<Vec<Bytes>, ThreeFsError> {
    let path = reg_file.path().to_path_buf();
    let path_for_task = path.clone();
    crate::provider::spawn_blocking_compat(move || -> Result<Vec<Bytes>, ThreeFsError> {
        let mut out = Vec::with_capacity(ranges.len());
        for r in ranges {
            if r.start == r.end {
                out.push(Bytes::new());
                continue;
            }
            let len_u64 = r.end - r.start;
            let len = usize::try_from(len_u64).map_err(|_| ThreeFsError::InvalidRange {
                path: path_for_task.clone(),
                start: r.start,
                end: r.end,
            })?;
            let mut dst = AlignedHeapBytes::new_zeroed(len);
            let mut done = 0usize;
            while done < len {
                let remaining = len - done;
                let offset = r.start + done as u64;
                // SAFETY: dst has `len` bytes and `done + remaining <= len`;
                // pread writes into the exclusively owned buffer.
                let rc = unsafe {
                    libc::pread(
                        reg_file.raw_fd(),
                        dst.as_mut_ptr().add(done).cast(),
                        remaining,
                        offset as libc::off_t,
                    )
                };
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    return Err(ThreeFsError::Io {
                        path: path_for_task.clone(),
                        source: err,
                    });
                }
                if rc == 0 {
                    return Err(ThreeFsError::UnexpectedEof {
                        path: path_for_task.clone(),
                        offset: r.start,
                        expected: len,
                        actual: done,
                        file_size: reg_file.size(),
                    });
                }
                done += rc as usize;
            }
            out.push(dst.into_bytes());
        }
        Ok(out)
    })
    .await
    .map_err(|e| ThreeFsError::Internal {
        message: format!("pread fallback join error: {e}"),
    })?
}

#[cfg(test)]
#[allow(
    clippy::single_range_in_vec_init,
    clippy::reversed_empty_ranges,
    clippy::field_reassign_with_default
)]
mod tests {
    use super::*;
    use hf3fs_usrbio_sys::{CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio};
    use lance_core::utils::allocation_extent::{MAX_READ_PADDING, extent_containing};
    use std::io::Write;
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

    fn check_pattern(bytes: &[u8], file_offset: u64) {
        for (i, &b) in bytes.iter().enumerate() {
            assert_eq!(
                b,
                pattern_byte(file_offset + i as u64),
                "mismatch at {file_offset}+{i}"
            );
        }
    }

    fn test_config(shards: usize, iov_bytes: usize, ior_entries: u32) -> ThreeFsConfig {
        let mut c = ThreeFsConfig::default();
        c.shards = shards;
        c.iov_bytes = iov_bytes;
        c.ior_entries = ior_entries;
        c.max_batched_ranges = (ior_entries as usize).min(64);
        c.reaper_poll_ms = 25;
        c.shutdown_drain_timeout_ms = 1000;
        c.max_cached_fds = 64;
        c
    }

    struct Harness {
        pool: Arc<UsrBioReactorPool>,
        norm: Arc<NormalizedUsrBio<MockRawUsrBio>>,
        counters: CountersHandle,
        faults: Arc<MockFaultConfig>,
    }

    fn harness_with(config: ThreeFsConfig, faults: Arc<MockFaultConfig>) -> Harness {
        let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
        let counters = raw.counters();
        let norm = Arc::new(NormalizedUsrBio::new(raw));
        let sys: Arc<dyn UsrBioSys> = norm.clone();
        let pool = UsrBioReactorPool::new(config, sys, CString::new("/mock/3fs").unwrap()).unwrap();
        Harness {
            pool,
            norm,
            counters,
            faults,
        }
    }

    fn harness(shards: usize, iov_bytes: usize, ior_entries: u32) -> Harness {
        harness_with(
            test_config(shards, iov_bytes, ior_entries),
            Arc::new(MockFaultConfig::new()),
        )
    }

    #[test]
    fn fd_reg_features_detection_and_pool_creation() {
        let dir = tempfile::tempdir().unwrap();
        let iovs = dir.path().join("3fs-virt/iovs");
        std::fs::create_dir_all(&iovs).unwrap();
        let mut cfg = test_config(4, 8 << 20, 32);
        cfg.fallback_pread_on_shm_exhausted = false;
        let mount = CString::new(dir.path().to_str().unwrap()).unwrap();
        assert!(!mount_supports_fd_reg(&mount));

        // `features` symlink target may be `none` or `fd-reg`.
        std::os::unix::fs::symlink("none", iovs.join("features")).unwrap();
        assert!(!mount_supports_fd_reg(&mount));
        std::fs::remove_file(iovs.join("features")).unwrap();
        std::os::unix::fs::symlink("fd-reg", iovs.join("features")).unwrap();
        assert!(mount_supports_fd_reg(&mount));

        let raw = MockRawUsrBio::new();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
        let _pool = UsrBioReactorPool::new(cfg, sys, mount).unwrap();
    }

    #[test]
    fn strict_batch_flag_only_on_vnext() {
        for (abi, expect) in [
            (ThreeFsAbiGeneration::Vnext, true),
            (ThreeFsAbiGeneration::Main, false),
        ] {
            let raw = MockRawUsrBio::new();
            raw.set_abi_generation(abi);
            let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
            let mut cfg = test_config(1, 8 << 20, 16);
            cfg.strict_batch = true;
            cfg.max_batched_ranges = 8;
            let pool =
                UsrBioReactorPool::new(cfg, sys, CString::new("/mock/3fs").unwrap()).unwrap();
            let shard = pool.get_or_create_shard(0).unwrap();
            // SAFETY: test reads the immutable ior after creation, before submit.
            let flags = unsafe { (*shard.core.ior_ptr()).flags };
            assert_eq!(
                flags & HF3FS_IOR_STRICT_BATCH != 0,
                expect,
                "abi={abi:?} flags={flags:#x}"
            );
            drop(shard);
            drop(pool);
        }
    }

    async fn wait_until<F: Fn() -> bool>(timeout: Duration, what: &str, f: F) {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("wait_until timed out after {timeout:?}: {what}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn t7_1_batch_single_submit_and_compact_extents() {
        let h = harness(1, 64 << 20, 2048);
        let file = pattern_file(64 << 20);
        let ranges: Vec<Range<u64>> = (0..64u64)
            .map(|i| {
                let off = 13 + i * 65537;
                off..off + 3071
            })
            .collect();
        let out = h
            .pool
            .read_ranges(file.path(), Some(64 << 20), &ranges)
            .await
            .unwrap();
        assert_eq!(out.len(), 64);
        for (b, r) in out.iter().zip(ranges.iter()) {
            check_pattern(b, r.start);
            assert_eq!(b.as_ptr() as usize % 64, 0);
            let ext = extent_containing(b.as_ptr()).expect("registered extent");
            assert!(b.as_ptr() as usize + b.len() <= ext.end());
            assert!(ext.len - b.len() <= MAX_READ_PADDING);
        }
        assert_eq!(h.counters.prep_io_calls(), 64);
        assert_eq!(h.counters.submit_io_calls(), 1);
        drop(out);
        drop(h.pool);
        assert_eq!(h.counters.live_iors(), 0);
        assert_eq!(h.counters.live_iovs(), 0);
        assert_eq!(h.counters.live_reg_fds(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn t7_2_single_ring_multi_batch_pipeline() {
        let h = harness(1, 64 << 20, 128);
        h.faults
            .set_completion_delay(Some(Duration::from_millis(5)..Duration::from_millis(6)));
        let file = pattern_file(2 << 20);
        let mut tasks = Vec::new();
        for batch in 0..8u64 {
            let pool = Arc::clone(&h.pool);
            let path = file.path().to_path_buf();
            tasks.push(tokio::spawn(async move {
                let ranges: Vec<Range<u64>> = (0..16u64)
                    .map(|i| {
                        let off = batch * 65536 + i * 1024;
                        off..off + 1024
                    })
                    .collect();
                let out = pool.read_ranges(&path, None, &ranges).await.unwrap();
                for (b, r) in out.iter().zip(ranges.iter()) {
                    check_pattern(b, r.start);
                }
                out.len()
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap(), 16);
        }
        wait_until(Duration::from_secs(2), "ring permits restored", || {
            h.pool.diagnostics()[0]
                .as_ref()
                .is_some_and(|d| d.available_ring_permits == 128)
        })
        .await;
        drop(h.pool);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn t7_3_large_stripe_and_zc_full_transient_fallback() {
        // (1) 60 MiB stripe assembly
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(60 << 20);
            let out = h
                .pool
                .read_ranges(file.path(), Some(60 << 20), &[0..60 << 20])
                .await
                .unwrap();
            assert_eq!(out.len(), 1);
            let b = &out[0];
            assert_eq!(b.len(), 60 << 20);
            assert_eq!(b.as_ptr() as usize % 64, 0);
            check_pattern(b, 0);
            let diag = h.pool.diagnostics()[0].unwrap();
            assert_eq!(diag.stats.stripe_reads, 1);
            assert_eq!(diag.allocated_transient_pages, 0);
            assert_eq!(h.counters.prep_io_calls(), 8);
            drop(out);
            drop(h.pool);
            assert_eq!(h.counters.live_iors(), 0);
            assert_eq!(h.counters.live_iovs(), 0);
        }
        // (2) ZC full (48 MiB held), 32 concurrent 64 KiB transient reads
        {
            let h = harness(1, 64 << 20, 256);
            let shard = h.pool.get_or_create_shard(0).unwrap();
            let lease = shard
                .arena()
                .try_alloc_zero_copy(48 << 20)
                .unwrap()
                .expect("48 MiB ZC");
            let held = Bytes::from_owner(lease);
            let file = pattern_file(64 * 1024 + 4096);
            let mut tasks = Vec::new();
            for i in 0..32u64 {
                let pool = Arc::clone(&h.pool);
                let path = file.path().to_path_buf();
                tasks.push(tokio::spawn(async move {
                    let off = i * 64;
                    let r = off..off + 64 * 1024;
                    let out = pool
                        .read_ranges(&path, None, std::slice::from_ref(&r))
                        .await
                        .unwrap();
                    check_pattern(&out[0], r.start);
                    out.len()
                }));
            }
            for t in tasks {
                assert_eq!(t.await.unwrap(), 1);
            }
            let diag = h.pool.diagnostics()[0].unwrap();
            assert_eq!(diag.allocated_transient_pages, 0);
            assert_eq!(diag.allocated_zc_pages, 48 << 20 >> 12);
            assert!(shard.arena().zc_contention_fallbacks() >= 32);
            assert!(diag.stats.transient_reads >= 32);
            drop(held);
            drop(shard);
            drop(h.pool);
            assert_eq!(h.counters.live_iors(), 0);
            assert_eq!(h.counters.live_iovs(), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t7_4_short_read_bounds_invalid_and_empty_ranges() {
        let h = harness(1, 64 << 20, 64);
        let file = pattern_file(16 * 1024);
        h.faults.set_short_read_max_bytes(Some(1024));
        let err = h
            .pool
            .read_ranges(file.path(), None, &[0..4096])
            .await
            .unwrap_err();
        match err {
            ThreeFsError::UnexpectedEof {
                expected, actual, ..
            } => {
                assert_eq!(expected, 4096);
                assert_eq!(actual, 1024);
            }
            other => panic!("unexpected {other:?}"),
        }
        h.faults.set_short_read_max_bytes(None);
        wait_until(Duration::from_secs(2), "short read pages freed", || {
            h.pool.diagnostics()[0]
                .as_ref()
                .is_some_and(|d| d.allocated_zc_pages == 0)
        })
        .await;

        let prep_before = h.counters.prep_io_calls();
        let err = h
            .pool
            .read_ranges(file.path(), None, &[8..20 * 1024])
            .await
            .unwrap_err();
        assert!(matches!(err, ThreeFsError::RangeOutOfBounds { .. }));
        let err = h
            .pool
            .read_ranges(file.path(), None, &[10..5])
            .await
            .unwrap_err();
        assert!(matches!(err, ThreeFsError::InvalidRange { .. }));
        let err = h
            .pool
            .read_ranges(file.path(), None, &[0..0, 10..5])
            .await
            .unwrap_err();
        assert!(matches!(err, ThreeFsError::InvalidRange { .. }));
        assert_eq!(h.counters.prep_io_calls(), prep_before);

        let out = h
            .pool
            .read_ranges(file.path(), None, &[0..0, 0..16, 16..16])
            .await
            .unwrap();
        assert_eq!(out.len(), 3);
        assert!(out[0].is_empty());
        assert_eq!(out[1].len(), 16);
        check_pattern(&out[1], 0);
        assert!(out[2].is_empty());
        // all-empty request works without any I/O
        let prep_before = h.counters.prep_io_calls();
        let out = h
            .pool
            .read_ranges(file.path(), None, &[5..5, 99..99])
            .await
            .unwrap();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|b| b.is_empty()));
        assert_eq!(h.counters.prep_io_calls(), prep_before);
        drop(out);
        drop(h.pool);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t7_5_zero_copy_false_and_shm_fallback() {
        // zero_copy=false
        {
            let mut cfg = test_config(1, 64 << 20, 64);
            cfg.zero_copy = false;
            let h = harness_with(cfg, Arc::new(MockFaultConfig::new()));
            let file = pattern_file(12 << 20);
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..65536, 0..10 << 20])
                .await
                .unwrap();
            check_pattern(&out[0], 0);
            check_pattern(&out[1], 0);
            let d = h.pool.diagnostics()[0].unwrap();
            assert_eq!(d.stats.zc_reads, 0);
            assert!(d.stats.transient_reads >= 1);
            assert!(d.stats.stripe_reads >= 1);
            assert_eq!(d.allocated_zc_pages, 0);
            drop(out);
            drop(h.pool);
        }
        // ShmExhausted fallback=true
        {
            let h = harness(1, 64 << 20, 64);
            h.faults.fail_next_iov_create_once(libc::ENOSPC);
            let file = pattern_file(8192);
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            check_pattern(&out[0], 0);
            assert_eq!(out[0].as_ptr() as usize % 64, 0);
            assert_eq!(h.counters.live_iors(), 0);
            drop(out);
            // fault consumed: next read lazily creates the shard
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            check_pattern(&out[0], 0);
            assert_eq!(h.counters.live_iors(), 1);
            drop(out);
            drop(h.pool);
            assert_eq!(h.counters.live_iors(), 0);
            assert_eq!(h.counters.live_iovs(), 0);
        }
        // ShmExhausted fallback=false
        {
            let mut cfg = test_config(1, 64 << 20, 64);
            cfg.fallback_pread_on_shm_exhausted = false;
            let h = harness_with(cfg, Arc::new(MockFaultConfig::new()));
            h.faults.fail_next_iov_create_once(libc::ENOSPC);
            let file = pattern_file(8192);
            let err = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap_err();
            match err {
                ThreeFsError::ShmExhausted {
                    shard_id,
                    iov_bytes,
                    source,
                } => {
                    assert_eq!(shard_id, 0);
                    assert_eq!(iov_bytes, 64 << 20);
                    assert_eq!(source, SysError::Errno(libc::ENOSPC));
                }
                other => panic!("unexpected {other:?}"),
            }
            assert_eq!(h.counters.live_iors(), 0);
            assert_eq!(h.counters.live_iovs(), 0);
            drop(h.pool);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t8_partial_prep_failure_and_submit_resubmit() {
        // Scenario B: 17th prep fails
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(64 * 1024);
            let ranges: Vec<Range<u64>> = (0..32u64).map(|i| i * 1024..(i + 1) * 1024).collect();
            h.faults.fail_nth_prep_once(17, libc::EAGAIN);
            let err = h
                .pool
                .read_ranges(file.path(), None, &ranges)
                .await
                .unwrap_err();
            match err {
                ThreeFsError::Sys(SysError::Errno(code)) => assert_eq!(code, libc::EAGAIN),
                other => panic!("unexpected {other:?}"),
            }
            wait_until(Duration::from_secs(2), "after partial prep failure", || {
                h.pool.diagnostics()[0].as_ref().is_some_and(|d| {
                    d.available_ring_permits == 64
                        && d.allocated_zc_pages == 0
                        && d.stats.reaped_abandoned_ios >= 16
                })
            })
            .await;
            let d = h.pool.diagnostics()[0].unwrap();
            assert_eq!(d.stats.spurious_cqe_count, 0);
            assert_eq!(d.stats.prep_failures, 1);
            drop(h.pool);
        }
        // B-2a execute_prepped_on_submit_error = true
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(16 * 1024);
            h.faults.fail_next_submit_once(libc::EIO);
            h.faults.set_execute_prepped_on_submit_error(true);
            h.faults
                .set_completion_delay(Some(Duration::from_millis(10)..Duration::from_millis(11)));
            let ranges: Vec<Range<u64>> = (0..4u64).map(|i| i * 1024..(i + 1) * 1024).collect();
            let err = h
                .pool
                .read_ranges(file.path(), None, &ranges)
                .await
                .unwrap_err();
            assert!(matches!(err, ThreeFsError::Sys(SysError::Errno(code)) if code == libc::EIO));
            wait_until(Duration::from_secs(2), "B-2a reaped", || {
                h.pool.diagnostics()[0].as_ref().is_some_and(|d| {
                    d.available_ring_permits == 64
                        && d.allocated_zc_pages == 0
                        && d.stats.reaped_abandoned_ios == 4
                })
            })
            .await;
            assert_eq!(h.pool.diagnostics()[0].unwrap().stats.submit_failures, 1);
            drop(h.pool);
        }
        // B-2b execute_prepped_on_submit_error = false -> reaper resubmit
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(16 * 1024);
            h.faults.fail_next_submit_once(libc::EIO);
            h.faults.set_execute_prepped_on_submit_error(false);
            let ranges: Vec<Range<u64>> = (0..4u64).map(|i| i * 1024..(i + 1) * 1024).collect();
            let err = h
                .pool
                .read_ranges(file.path(), None, &ranges)
                .await
                .unwrap_err();
            assert!(matches!(err, ThreeFsError::Sys(SysError::Errno(code)) if code == libc::EIO));
            wait_until(
                Duration::from_secs(2),
                "B-2b resubmitted and reaped",
                || {
                    h.pool.diagnostics()[0].as_ref().is_some_and(|d| {
                        d.available_ring_permits == 64
                            && d.allocated_zc_pages == 0
                            && d.stats.reaped_abandoned_ios == 4
                    })
                },
            )
            .await;
            assert_eq!(h.pool.diagnostics()[0].unwrap().stats.submit_failures, 1);
            drop(h.pool);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t11_reactor_errors_and_shutdown() {
        // 1. negative CQE
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(8192);
            h.faults.inject_cqe_errno_once(libc::EIO);
            let err = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap_err();
            assert!(matches!(err, ThreeFsError::Sys(SysError::Errno(code)) if code == libc::EIO));
            wait_until(Duration::from_secs(2), "negative cqe pages freed", || {
                h.pool.diagnostics()[0]
                    .as_ref()
                    .is_some_and(|d| d.available_ring_permits == 64 && d.allocated_zc_pages == 0)
            })
            .await;
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            check_pattern(&out[0], 0);
            drop(out);
            drop(h.pool);
        }
        // 2. EINTR injection
        {
            let h = harness(1, 64 << 20, 64);
            let file = pattern_file(8192);
            h.faults.set_inject_wait_eintr_once();
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            check_pattern(&out[0], 0);
            drop(out);
            drop(h.pool);
        }
        // 3. reaper fatal wait error
        {
            let mut cfg = test_config(1, 64 << 20, 64);
            cfg.reaper_poll_ms = 200;
            let h = harness_with(cfg, Arc::new(MockFaultConfig::new()));
            let file = pattern_file(8192);
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            drop(out);
            let baseline_preps = h.counters.prep_io_calls();
            h.faults
                .set_completion_delay(Some(Duration::from_secs(1)..Duration::from_millis(1100)));
            let pool = Arc::clone(&h.pool);
            let path = file.path().to_path_buf();
            let task = tokio::spawn(async move { pool.read_ranges(&path, None, &[0..4096]).await });
            wait_until(
                Duration::from_secs(1),
                "entry prepped before fatal wait",
                || h.counters.prep_io_calls() > baseline_preps,
            )
            .await;
            h.faults.fail_next_wait_once(libc::EINVAL);
            let err = task.await.unwrap().unwrap_err();
            match err {
                ThreeFsError::ReaperExited { shard_id, token_id } => {
                    assert_eq!(shard_id, 0);
                    assert!(token_id.is_some());
                }
                other => panic!("unexpected {other:?}"),
            }
            wait_until(Duration::from_secs(1), "reaper dead set", || {
                h.pool.diagnostics()[0]
                    .as_ref()
                    .is_some_and(|d| d.reaper_dead)
            })
            .await;
            let diag = h.pool.diagnostics()[0].unwrap();
            assert_eq!(diag.stats.reaper_errors, 1);
            let err = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap_err();
            assert!(matches!(err, ThreeFsError::ReaperExited { .. }));
            drop(h.pool);
            assert_eq!(h.counters.ior_destroy_calls(), 0);
        }
        // 4. shutdown drain timeout leaks core, does not call ior_destroy
        {
            let mut cfg = test_config(1, 64 << 20, 64);
            cfg.shutdown_drain_timeout_ms = 50;
            cfg.reaper_poll_ms = 25;
            let h = harness_with(cfg, Arc::new(MockFaultConfig::new()));
            let file = pattern_file(8192);
            let out = h
                .pool
                .read_ranges(file.path(), None, &[0..4096])
                .await
                .unwrap();
            drop(out);
            h.faults
                .set_completion_delay(Some(Duration::from_millis(300)..Duration::from_millis(310)));
            h.faults.set_execute_prepped_on_submit_error(false);
            let pool = Arc::clone(&h.pool);
            let path = file.path().to_path_buf();
            let baseline_preps = h.counters.prep_io_calls();
            // Warm shard worker already used default delay for first read; now
            // spawn an in-flight read and abort it after prep.
            let _ = baseline_preps;
            let task = tokio::spawn(async move { pool.read_ranges(&path, None, &[0..4096]).await });
            wait_until(Duration::from_secs(1), "second read prepped", || {
                let _ = h.counters.prep_io_calls();
                h.counters.prep_io_calls() >= 2
            })
            .await;
            task.abort();
            let _ = task.await;
            let start = Instant::now();
            drop(h.pool);
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_millis(500),
                "drop took {elapsed:?}"
            );
            assert_eq!(h.counters.ior_destroy_calls(), 0);
            assert_eq!(h.counters.iov_destroy_calls(), 0);
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        // 5. idle drop latency bounded by reaper_poll_ms
        {
            let mut cfg = test_config(4, 8 << 20, 16);
            cfg.reaper_poll_ms = 25;
            let h = harness_with(cfg, Arc::new(MockFaultConfig::new()));
            let file = pattern_file(8192);
            for i in 0..4u64 {
                let out = h
                    .pool
                    .read_ranges(file.path(), None, &[i * 1024..i * 1024 + 512])
                    .await
                    .unwrap();
                drop(out);
            }
            assert_eq!(h.counters.live_iovs(), 4);
            let start = Instant::now();
            drop(h.pool);
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_millis(200),
                "idle drop took {elapsed:?}"
            );
            assert_eq!(h.counters.ior_destroy_calls(), 4);
            assert_eq!(h.counters.live_iors(), 0);
            assert_eq!(h.counters.live_iovs(), 0);
            drop(h.norm);
        }
    }
}

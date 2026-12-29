// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Dual-region USRBIO shared-memory arena.
//!
//! Each `IovPageArena` maps one contiguous `Hf3fsIov` (allocated with
//! `iovcreate(..., block_size = 0)`) and splits it into two physically disjoint
//! 4 KiB page regions:
//!
//! - **Zero-copy region** `[0, zc_bytes)`: non-blocking `try_alloc_zero_copy`
//!   hands out contiguous page runs as [`IovSliceLease`] registered in
//!   `lance_core`'s global allocation extent table, suitable for
//!   `Bytes::from_owner` and `FullZip`'s compact-buffer zero-copy path.
//! - **Transient region** `[zc_bytes, total_bytes)`: bounded page runs that are
//!   never wrapped into externally-owned `Bytes`; used by `alloc_transient` for
//!   deadlock-free fallback when zero-copy is unavailable.

use std::collections::BTreeMap;
use std::ffi::CStr;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use hf3fs_usrbio_sys::{Hf3fsIov, UsrBioSys};
use lance_core::utils::allocation_extent::{ExtentRegistration, register_extent};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::error::ThreeFsError;
use crate::fork_guard::PidGuard;

pub const IOV_PAGE_SIZE: usize = 4096;
pub const MIN_ARENA_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_ARENA_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_TRANSIENT_CHUNK_CAP: usize = 8 * 1024 * 1024;

const MIN_TRANSIENT_BYTES: usize = 4 * 1024 * 1024;
const MAX_TRANSIENT_BYTES: usize = 16 * 1024 * 1024;

fn align_up(value: usize, align: usize) -> usize {
    value.div_ceil(align) * align
}

#[derive(Debug)]
struct BitmapRegion {
    page_count: u32,
    words: Vec<u64>,
    free_pages: u32,
    next_search: usize,
    #[cfg(debug_assertions)]
    active: BTreeMap<u32, u32>,
}

impl BitmapRegion {
    fn new(page_count: u32) -> Self {
        assert!(page_count > 0);
        let word_count = (page_count as usize).div_ceil(64);
        let mut words = vec![0u64; word_count];
        let rem = (page_count as usize) % 64;
        if rem != 0 {
            let last = words.len() - 1;
            words[last] |= u64::MAX << rem;
        }
        Self {
            page_count,
            words,
            free_pages: page_count,
            next_search: 0,
            #[cfg(debug_assertions)]
            active: BTreeMap::new(),
        }
    }

    fn find_run_in_range(&self, lo: usize, hi: usize, need: usize) -> Option<usize> {
        let mut i = lo;
        while i < hi {
            let w = i / 64;
            let bit = i % 64;
            let word = self.words[w];
            let shifted = (!word) >> bit;
            if shifted == 0 {
                i = ((w + 1) * 64).min(hi);
                continue;
            }
            let skip = shifted.trailing_zeros() as usize;
            let run_start = i + skip;
            if run_start >= hi {
                return None;
            }
            let mut run_end = run_start;
            while run_end < hi {
                let ww = run_end / 64;
                let bb = run_end % 64;
                let free = (!self.words[ww]) >> bb;
                let ones = free.trailing_ones() as usize;
                let max_bits = 64 - bb;
                let avail = ones.min(hi - run_end);
                run_end += avail;
                if run_end - run_start >= need {
                    break;
                }
                if ones < max_bits || run_end >= hi {
                    break;
                }
            }
            if run_end - run_start >= need {
                return Some(run_start);
            }
            i = run_end;
        }
        None
    }

    fn mark_used(&mut self, start: usize, count: usize) {
        let mut pos = start;
        let mut remaining = count;
        while remaining > 0 {
            let w = pos / 64;
            let bit = pos % 64;
            let chunk = remaining.min(64 - bit);
            let mask = if chunk == 64 {
                u64::MAX
            } else {
                ((1u64 << chunk) - 1) << bit
            };
            self.words[w] |= mask;
            pos += chunk;
            remaining -= chunk;
        }
    }

    fn mark_free(&mut self, start: usize, count: usize) {
        let mut pos = start;
        let mut remaining = count;
        while remaining > 0 {
            let w = pos / 64;
            let bit = pos % 64;
            let chunk = remaining.min(64 - bit);
            let mask = if chunk == 64 {
                u64::MAX
            } else {
                ((1u64 << chunk) - 1) << bit
            };
            self.words[w] &= !mask;
            pos += chunk;
            remaining -= chunk;
        }
    }

    fn alloc(&mut self, pages: u32) -> Option<u32> {
        if pages == 0 || pages > self.page_count || self.free_pages < pages {
            return None;
        }
        let n = self.page_count as usize;
        let need = pages as usize;
        let from = self.next_search % n;
        let found = self
            .find_run_in_range(from, n, need)
            .or_else(|| self.find_run_in_range(0, from, need))?;
        #[cfg(debug_assertions)]
        {
            let start = found as u32;
            let end = start + pages;
            if let Some((&prev_start, &prev_len)) = self.active.range(..end).next_back() {
                assert!(
                    prev_start + prev_len <= start,
                    "overlapping bitmap allocation: prev=[{prev_start},{}) new=[{start},{end})",
                    prev_start + prev_len
                );
            }
            assert!(
                !self.active.contains_key(&start),
                "duplicate bitmap allocation"
            );
            self.active.insert(start, pages);
        }
        self.mark_used(found, need);
        self.free_pages -= pages;
        self.next_search = (found + need) % n;
        Some(found as u32)
    }

    fn free(&mut self, start: u32, count: u32) {
        let end = start.checked_add(count).expect("page range overflow");
        assert!(end <= self.page_count, "free out of region bounds");
        assert!(
            count > 0 && self.free_pages + count <= self.page_count,
            "invalid page free count"
        );
        #[cfg(debug_assertions)]
        {
            let removed = self.active.remove(&start);
            assert_eq!(removed, Some(count), "free of unknown allocation {start}");
        }
        self.mark_free(start as usize, count as usize);
        self.free_pages += count;
        self.next_search = self.next_search.min(start as usize);
    }

    fn allocated_pages(&self) -> u32 {
        self.page_count - self.free_pages
    }

    fn free_pages(&self) -> u32 {
        self.free_pages
    }
}

#[derive(Debug, Default)]
struct ArenaStats {
    zc_contention_fallbacks: AtomicUsize,
    zc_oversize_bypasses: AtomicUsize,
}

/// Physical dual-region page arena over one 3FS USRBIO `Hf3fsIov`.
pub struct IovPageArena {
    sys: Arc<dyn UsrBioSys>,
    raw_iov: Hf3fsIov,
    total_bytes: usize,
    zc_bytes: usize,
    transient_bytes: usize,
    transient_start_page: u32,
    max_chunk_bytes: usize,
    zc_region: Mutex<BitmapRegion>,
    transient_region: Mutex<BitmapRegion>,
    transient_notify: Notify,
    pid_guard: PidGuard,
    stats: ArenaStats,
}

// SAFETY: `raw_iov` is written only during construction and read/destroyed in
// Drop (exclusive &mut self when Arc refcount hits zero). The backing mapping
// is kept alive by `Arc<IovPageArena>` in every lease; disjoint page ranges
// are protected by the two `Mutex<BitmapRegion>` bitmaps.
unsafe impl Send for IovPageArena {}
unsafe impl Sync for IovPageArena {}

impl fmt::Debug for IovPageArena {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IovPageArena")
            .field("total_bytes", &self.total_bytes)
            .field("zc_bytes", &self.zc_bytes)
            .field("transient_bytes", &self.transient_bytes)
            .field("max_chunk_bytes", &self.max_chunk_bytes)
            .finish_non_exhaustive()
    }
}

impl IovPageArena {
    pub fn create(
        sys: Arc<dyn UsrBioSys>,
        mount_point: &CStr,
        total_bytes: usize,
        numa: i32,
    ) -> Result<Arc<Self>, ThreeFsError> {
        if total_bytes < MIN_ARENA_BYTES || !total_bytes.is_multiple_of(IOV_PAGE_SIZE) {
            return Err(ThreeFsError::InvalidArenaSize {
                size: total_bytes,
                min: MIN_ARENA_BYTES,
            });
        }
        let pid_guard = PidGuard::new();
        let mut raw_iov = Hf3fsIov::zeroed();
        // SAFETY: iovcreate writes into the caller-owned Hf3fsIov; block_size
        // is fixed to 0 so arbitrary multi-page ranges may be read in one IO.
        unsafe { sys.iov_create(&mut raw_iov, mount_point, total_bytes, 0, numa)? };

        let base = raw_iov.base as usize;
        if raw_iov.base.is_null()
            || !base.is_multiple_of(IOV_PAGE_SIZE)
            || raw_iov.size != total_bytes
        {
            let base_addr = raw_iov.base as usize;
            let size = raw_iov.size;
            if pid_guard.is_owner_process() {
                // SAFETY: rollback the successfully-created iov.
                unsafe { sys.iov_destroy(&mut raw_iov) };
            }
            return Err(ThreeFsError::Alignment {
                base: base_addr,
                size,
            });
        }

        let transient_bytes = align_up(
            (total_bytes / 4).clamp(MIN_TRANSIENT_BYTES, MAX_TRANSIENT_BYTES),
            IOV_PAGE_SIZE,
        );
        let transient_pages = (transient_bytes / IOV_PAGE_SIZE) as u32;
        let total_pages = (total_bytes / IOV_PAGE_SIZE) as u32;
        let zc_pages = total_pages - transient_pages;
        let zc_bytes = zc_pages as usize * IOV_PAGE_SIZE;
        let max_chunk_bytes = MAX_TRANSIENT_CHUNK_CAP.min(transient_bytes / 2);
        debug_assert!(zc_pages > 0 && max_chunk_bytes > 0);

        Ok(Arc::new(Self {
            sys,
            raw_iov,
            total_bytes,
            zc_bytes,
            transient_bytes,
            transient_start_page: zc_pages,
            max_chunk_bytes,
            zc_region: Mutex::new(BitmapRegion::new(zc_pages)),
            transient_region: Mutex::new(BitmapRegion::new(transient_pages)),
            transient_notify: Notify::new(),
            pid_guard,
            stats: ArenaStats::default(),
        }))
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    pub fn zc_bytes(&self) -> usize {
        self.zc_bytes
    }

    pub fn transient_bytes(&self) -> usize {
        self.transient_bytes
    }

    pub fn transient_max_chunk_bytes(&self) -> usize {
        self.max_chunk_bytes
    }

    /// Raw iov description for reactor `prep_io` calls. The returned reference
    /// is valid while this `IovPageArena` is kept alive.
    pub fn raw_iov(&self) -> &Hf3fsIov {
        &self.raw_iov
    }

    /// Plan transient chunking for `len` bytes without attempting ZC allocation.
    pub fn plan_transient_chunks(&self, len: usize) -> TransientChunkPlan {
        let max_chunk_len = self.max_chunk_bytes;
        let num_chunks = if len == 0 {
            0
        } else {
            len.div_ceil(max_chunk_len)
        };
        TransientChunkPlan {
            total_len: len,
            max_chunk_len,
            num_chunks,
        }
    }

    pub fn zc_contention_fallbacks(&self) -> usize {
        self.stats.zc_contention_fallbacks.load(Ordering::Relaxed)
    }

    pub fn zc_oversize_bypasses(&self) -> usize {
        self.stats.zc_oversize_bypasses.load(Ordering::Relaxed)
    }

    pub fn allocated_zc_pages(&self) -> u32 {
        self.zc_region.lock().allocated_pages()
    }

    pub fn allocated_transient_pages(&self) -> u32 {
        self.transient_region.lock().allocated_pages()
    }

    pub fn free_zc_pages(&self) -> u32 {
        self.zc_region.lock().free_pages()
    }

    pub fn free_transient_pages(&self) -> u32 {
        self.transient_region.lock().free_pages()
    }

    fn release_zero_copy_pages(&self, start_page: u32, page_count: u32) {
        self.zc_region.lock().free(start_page, page_count);
    }

    fn release_transient_pages(&self, start_page: u32, page_count: u32) {
        self.transient_region.lock().free(start_page, page_count);
        // Notify after releasing the bitmap lock, on every drop path.
        self.transient_notify.notify_waiters();
    }

    /// Non-blocking zero-copy allocation. Returns `Ok(None)` when `len` exceeds
    /// the zero-copy region or no contiguous free run exists; never waits.
    pub fn try_alloc_zero_copy(
        self: &Arc<Self>,
        len: usize,
    ) -> Result<Option<IovSliceLease>, ThreeFsError> {
        self.pid_guard.check_in_owner_process()?;
        if len == 0 {
            return Err(ThreeFsError::ZeroLength);
        }
        if len > self.zc_bytes {
            self.stats
                .zc_oversize_bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let pages = len.div_ceil(IOV_PAGE_SIZE);
        let rel_start = {
            let mut region = self.zc_region.lock();
            match region.alloc(pages as u32) {
                Some(start) => start,
                None => {
                    drop(region);
                    self.stats
                        .zc_contention_fallbacks
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(None);
                }
            }
        };
        let offset = rel_start as usize * IOV_PAGE_SIZE;
        // SAFETY: offset + pages * 4096 <= zc_bytes <= iov.size and the bitmap
        // exclusively owns this page range.
        let ptr = unsafe { self.raw_iov.base.add(offset) };
        let mut lease = IovSliceLease {
            ptr: NonNull::new(ptr).expect("iov base validated non-null"),
            valid_len: len,
            start_page: rel_start,
            page_count: pages as u32,
            extent_guard: None,
            arena: Arc::clone(self),
        };
        // Real signature: register_extent(start: *const u8, len: usize).
        // If this panics (debug duplicate key), unwinding drops `lease`, which
        // frees the page bitmap without touching the global map.
        let guard = register_extent(ptr as *const u8, pages * IOV_PAGE_SIZE);
        lease.extent_guard = Some(guard);
        Ok(Some(lease))
    }

    /// Internal unregistered zero-copy allocation for benchmark comparison only.
    #[allow(dead_code)]
    pub(crate) fn try_alloc_zero_copy_unregistered(
        self: &Arc<Self>,
        len: usize,
    ) -> Result<Option<IovSliceLease>, ThreeFsError> {
        self.pid_guard.check_in_owner_process()?;
        if len == 0 {
            return Err(ThreeFsError::ZeroLength);
        }
        if len > self.zc_bytes {
            self.stats
                .zc_oversize_bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let pages = len.div_ceil(IOV_PAGE_SIZE);
        let rel_start = match self.zc_region.lock().alloc(pages as u32) {
            Some(start) => start,
            None => {
                self.stats
                    .zc_contention_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        };
        let offset = rel_start as usize * IOV_PAGE_SIZE;
        // SAFETY: same invariant as try_alloc_zero_copy.
        let ptr = unsafe { self.raw_iov.base.add(offset) };
        Ok(Some(IovSliceLease {
            ptr: NonNull::new(ptr).expect("iov base validated non-null"),
            valid_len: len,
            start_page: rel_start,
            page_count: pages as u32,
            extent_guard: None,
            arena: Arc::clone(self),
        }))
    }

    /// Plan zero-copy vs transient chunking for one range of `len` bytes.
    pub fn plan_or_alloc_read(self: &Arc<Self>, len: usize) -> Result<ReadAllocPlan, ThreeFsError> {
        if len == 0 {
            return Ok(ReadAllocPlan::Empty);
        }
        if let Some(lease) = self.try_alloc_zero_copy(len)? {
            return Ok(ReadAllocPlan::ZeroCopy(lease));
        }
        let max_chunk_len = self.max_chunk_bytes;
        let num_chunks = len.div_ceil(max_chunk_len);
        Ok(ReadAllocPlan::TransientChunks(TransientChunkPlan {
            total_len: len,
            max_chunk_len,
            num_chunks,
        }))
    }

    /// Async bounded transient allocation; cancel-safe and deadlock-free via
    /// `Notified::enable` before the bitmap check.
    pub async fn alloc_transient(
        self: &Arc<Self>,
        chunk_len: usize,
    ) -> Result<TransientSliceLease, ThreeFsError> {
        self.pid_guard.check_in_owner_process()?;
        if chunk_len == 0 {
            return Err(ThreeFsError::ZeroLength);
        }
        if chunk_len > self.max_chunk_bytes {
            return Err(ThreeFsError::TransientChunkTooLarge {
                requested: chunk_len,
                max_chunk: self.max_chunk_bytes,
            });
        }
        let pages = chunk_len.div_ceil(IOV_PAGE_SIZE) as u32;
        loop {
            self.pid_guard.check_in_owner_process()?;
            let mut notified = std::pin::pin!(self.transient_notify.notified());
            notified.as_mut().enable();
            let rel_start = self.transient_region.lock().alloc(pages);
            if let Some(rel_start) = rel_start {
                let phys_page = self.transient_start_page as usize + rel_start as usize;
                let offset = phys_page * IOV_PAGE_SIZE;
                // SAFETY: phys_page range lies inside transient region of iov.
                let ptr = unsafe { self.raw_iov.base.add(offset) };
                return Ok(TransientSliceLease {
                    ptr: NonNull::new(ptr).expect("iov base validated non-null"),
                    valid_len: chunk_len,
                    start_page: rel_start,
                    page_count: pages,
                    arena: Arc::clone(self),
                });
            }
            notified.await;
        }
    }
}

impl Drop for IovPageArena {
    fn drop(&mut self) {
        debug_assert_eq!(self.zc_region.lock().allocated_pages(), 0);
        debug_assert_eq!(self.transient_region.lock().allocated_pages(), 0);
        if self.pid_guard.is_owner_process() {
            // SAFETY: only the creating process may destroy the iov; a forked
            // child must skip iovdestroy (it shm_unlinks the parent's iov).
            unsafe { self.sys.iov_destroy(&mut self.raw_iov) };
        }
    }
}

/// Plan returned by [`IovPageArena::plan_or_alloc_read`].
#[derive(Debug)]
pub enum ReadAllocPlan {
    Empty,
    ZeroCopy(IovSliceLease),
    TransientChunks(TransientChunkPlan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransientChunkPlan {
    pub total_len: usize,
    pub max_chunk_len: usize,
    pub num_chunks: usize,
}

impl TransientChunkPlan {
    /// Yields `(chunk_offset, chunk_len)` for each chunk; the final chunk may
    /// be shorter than `max_chunk_len`.
    pub fn chunks(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        (0..self.num_chunks).map(move |i| {
            let off = i * self.max_chunk_len;
            let len = (self.total_len - off).min(self.max_chunk_len);
            (off, len)
        })
    }
}

/// Zero-copy lease over a contiguous run in the zero-copy region.
#[derive(Debug)]
pub struct IovSliceLease {
    ptr: NonNull<u8>,
    valid_len: usize,
    start_page: u32,
    page_count: u32,
    extent_guard: Option<ExtentRegistration>,
    arena: Arc<IovPageArena>,
}

// SAFETY:
// 1. The lease exclusively owns its page range in the ZC bitmap region.
// 2. Bytes::from_owner is constructed only after the Reaper receives the CQE,
//    after which the memory is read-only.
// 3. Arc<IovPageArena> keeps the underlying Hf3fsIov mapping alive until the
//    last lease (and therefore the last Bytes) is dropped.
// 4. NonNull<u8> is !Send; this explicit impl satisfies Bytes::from_owner's
//    `T: AsRef<[u8]> + Send + 'static` bound.
unsafe impl Send for IovSliceLease {}
unsafe impl Sync for IovSliceLease {}

impl IovSliceLease {
    #[inline]
    pub fn len(&self) -> usize {
        self.valid_len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.valid_len == 0
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }
}

impl AsRef<[u8]> for IovSliceLease {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: valid_len <= page_count * 4096; the page range stays
        // exclusively reserved while this lease is alive.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.valid_len) }
    }
}

impl Drop for IovSliceLease {
    fn drop(&mut self) {
        // Rule 1: unregister compact extent before the page address can be reused.
        drop(self.extent_guard.take());
        // Rule 2: remove debug overlap record and return bitmap pages.
        self.arena
            .release_zero_copy_pages(self.start_page, self.page_count);
    }
}

/// Bounded transient-region lease. Deliberately does not implement
/// `AsRef<[u8]>`, `Into<Bytes>`, or `Clone` so it can never be handed to
/// `Bytes::from_owner` and retained outside the arena.
#[derive(Debug)]
pub struct TransientSliceLease {
    ptr: NonNull<u8>,
    valid_len: usize,
    start_page: u32,
    page_count: u32,
    arena: Arc<IovPageArena>,
}

// SAFETY: exclusively owns its transient page range; `Arc<IovPageArena>`
// keeps the underlying mapping alive; mutable access requires `&mut self`.
unsafe impl Send for TransientSliceLease {}
unsafe impl Sync for TransientSliceLease {}

impl TransientSliceLease {
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.valid_len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.valid_len == 0
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: valid_len <= page_count * 4096, pages exclusively owned.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.valid_len) }
    }

    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: &mut self guarantees exclusive mutable access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.valid_len) }
    }

    /// Consume self: copy into a 64-byte aligned heap buffer and immediately
    /// release the transient pages (Drop calls free + notify_waiters).
    pub fn into_bytes_copy(self) -> Bytes {
        let out = AlignedHeapBytes::from_slice(self.as_slice());
        out.into_bytes()
    }
}

impl Drop for TransientSliceLease {
    fn drop(&mut self) {
        // Unconditional notification on every drop path.
        self.arena
            .release_transient_pages(self.start_page, self.page_count);
    }
}

/// 64-byte aligned heap buffer used by transient fallback copies.
#[derive(Debug)]
pub struct AlignedHeapBytes {
    ptr: NonNull<u8>,
    len: usize,
    cap: usize,
}

// SAFETY: exclusively owns a heap allocation with layout (cap, 64).
unsafe impl Send for AlignedHeapBytes {}
unsafe impl Sync for AlignedHeapBytes {}

impl AlignedHeapBytes {
    pub fn new_zeroed(cap: usize) -> Self {
        if cap == 0 {
            return Self {
                ptr: NonNull::dangling(),
                len: 0,
                cap: 0,
            };
        }
        let layout = std::alloc::Layout::from_size_align(cap, 64)
            .expect("invalid aligned layout for AlignedHeapBytes");
        // SAFETY: layout has non-zero size.
        let raw = unsafe { std::alloc::alloc_zeroed(layout) };
        if raw.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        // SAFETY: non-null checked above.
        let ptr = unsafe { NonNull::new_unchecked(raw) };
        Self { ptr, len: cap, cap }
    }

    pub fn from_slice(src: &[u8]) -> Self {
        if src.is_empty() {
            return Self::new_zeroed(0);
        }
        let mut out = Self::new_zeroed(src.len());
        // SAFETY: out.cap == src.len() and allocations do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), out.ptr.as_ptr(), src.len());
        }
        out.len = src.len();
        out
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: len <= cap and allocation is valid for self's lifetime.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        if self.len == 0 {
            return &mut [];
        }
        // SAFETY: len <= cap and &mut self guarantees exclusive access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Write `src` at `offset`; panics if out of bounds.
    pub fn write_at(&mut self, offset: usize, src: &[u8]) {
        let end = offset
            .checked_add(src.len())
            .expect("AlignedHeapBytes write_at overflow");
        assert!(end <= self.cap, "AlignedHeapBytes write_at out of bounds");
        if src.is_empty() {
            return;
        }
        // SAFETY: end <= cap and src does not overlap our allocation.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.as_ptr().add(offset), src.len());
        }
    }

    pub fn into_bytes(self) -> Bytes {
        if self.len == 0 {
            return Bytes::new();
        }
        Bytes::from_owner(self)
    }
}

impl AsRef<[u8]> for AlignedHeapBytes {
    fn as_ref(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: len <= cap and allocation is valid for self's lifetime.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedHeapBytes {
    fn drop(&mut self) {
        if self.cap == 0 {
            return;
        }
        // SAFETY: same (cap, 64) layout used at allocation time.
        unsafe {
            let layout = std::alloc::Layout::from_size_align_unchecked(self.cap, 64);
            std::alloc::dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use hf3fs_usrbio_sys::{CountersHandle, MockRawUsrBio, NormalizedUsrBio, UsrBioSys};
    use lance_core::utils::allocation_extent::{MAX_READ_PADDING, extent_containing};
    use std::ffi::CString;
    use std::time::Duration;

    fn make_arena(bytes: usize) -> (Arc<IovPageArena>, CountersHandle, Arc<dyn UsrBioSys>) {
        let raw = MockRawUsrBio::new();
        let counters = raw.counters();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
        let mount = CString::new("/mock/3fs").unwrap();
        let arena = IovPageArena::create(Arc::clone(&sys), &mount, bytes, -1).unwrap();
        (arena, counters, sys)
    }

    fn is_compact_registered(bytes: &Bytes) -> bool {
        let start = bytes.as_ptr() as usize;
        if !start.is_multiple_of(64) {
            return false;
        }
        let Some(extent) = extent_containing(bytes.as_ptr()) else {
            return false;
        };
        let Some(view_end) = start.checked_add(bytes.len()) else {
            return false;
        };
        view_end <= extent.end() && extent.len - bytes.len() <= MAX_READ_PADDING
    }

    #[test]
    fn compact_extent_and_send_across_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<IovPageArena>();
        assert_send_sync::<IovSliceLease>();
        assert_send_sync::<TransientSliceLease>();
        assert_send_sync::<AlignedHeapBytes>();

        let (arena, counters, _sys) = make_arena(DEFAULT_ARENA_BYTES);
        for &size in &[1usize, 3072, 4096, 20480, 32 * 1024 * 1024] {
            let lease = arena
                .try_alloc_zero_copy(size)
                .unwrap()
                .expect("zero-copy alloc");
            let bytes = Bytes::from_owner(lease);
            assert_eq!(bytes.len(), size);
            assert_eq!(bytes.as_ptr() as usize % 64, 0);
            assert!(is_compact_registered(&bytes));
            let extent = extent_containing(bytes.as_ptr()).expect("registered extent");
            assert_eq!(extent.len % 4096, 0);
            assert!(extent.len - bytes.len() < 4096);
            let addr = bytes.as_ptr() as usize;
            let ptr_addr = bytes.as_ptr() as usize;
            let handle = std::thread::spawn(move || {
                assert_eq!(bytes.len(), size);
                assert_eq!(bytes.as_ptr() as usize, addr);
                assert_eq!(bytes.as_ptr() as usize % 64, 0);
                drop(bytes);
            });
            handle.join().unwrap();
            assert!(extent_containing(ptr_addr as *const u8).is_none());
            assert_eq!(arena.allocated_zc_pages(), 0);
        }

        // AlignedHeapBytes: 0 B shortcut and aligned non-empty buffers.
        let empty = AlignedHeapBytes::from_slice(&[]).into_bytes();
        assert!(empty.is_empty());
        let src: Vec<u8> = (0..17u8).collect();
        let b17 = AlignedHeapBytes::from_slice(&src).into_bytes();
        assert_eq!(b17.as_ptr() as usize % 64, 0);
        assert_eq!(b17.as_ref(), src.as_slice());
        let big = vec![0xABu8; 8 * 1024 * 1024];
        let bbig = AlignedHeapBytes::from_slice(&big).into_bytes();
        assert_eq!(bbig.len(), big.len());
        assert_eq!(bbig.as_ptr() as usize % 64, 0);
        assert!(bbig.iter().all(|&b| b == 0xAB));
        let mut multi = AlignedHeapBytes::new_zeroed(16);
        multi.write_at(0, b"hello");
        multi.write_at(8, b"world!");
        let mb = multi.into_bytes();
        assert_eq!(&mb[..5], b"hello");
        assert_eq!(&mb[8..14], b"world!");

        drop(arena);
        assert_eq!(counters.iov_create_calls(), 1);
        assert_eq!(counters.iov_destroy_calls(), 1);
        assert_eq!(counters.live_iovs(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dual_zone_chunk_plan_and_transient_no_deadlock() {
        let (arena, counters, _sys) = make_arena(DEFAULT_ARENA_BYTES);
        assert_eq!(arena.zc_bytes(), 48 * 1024 * 1024);
        assert_eq!(arena.transient_bytes(), 16 * 1024 * 1024);
        assert_eq!(arena.transient_max_chunk_bytes(), 8 * 1024 * 1024);

        let full = arena
            .try_alloc_zero_copy(48 * 1024 * 1024)
            .unwrap()
            .expect("48MiB zc");
        let full_bytes = Bytes::from_owner(full);
        assert_eq!(arena.allocated_zc_pages(), 12288);
        assert!(arena.try_alloc_zero_copy(4096).unwrap().is_none());
        assert_eq!(arena.zc_contention_fallbacks(), 1);
        assert!(matches!(
            arena.try_alloc_zero_copy(0),
            Err(ThreeFsError::ZeroLength)
        ));
        assert!(matches!(
            arena.plan_or_alloc_read(0).unwrap(),
            ReadAllocPlan::Empty
        ));

        let all = {
            let arena = Arc::clone(&arena);
            async move {
                let mut handles = Vec::new();
                for task_id in 0..16usize {
                    let arena = Arc::clone(&arena);
                    handles.push(tokio::spawn(async move {
                        for round in 0..64usize {
                            let mut lease = arena
                                .alloc_transient(4 * 1024 * 1024)
                                .await
                                .expect("transient alloc");
                            assert_eq!(lease.len(), 4 * 1024 * 1024);
                            let s = lease.as_mut_slice();
                            s[..8].copy_from_slice(b"testdata");
                            let n = s.len();
                            s[n - 8..].copy_from_slice(b"enddata!");
                            tokio::task::yield_now().await;
                            if (round + task_id) % 7 == 0 {
                                drop(lease);
                            } else {
                                let bytes = lease.into_bytes_copy();
                                assert_eq!(bytes.as_ptr() as usize % 64, 0);
                                assert_eq!(bytes.len(), 4 * 1024 * 1024);
                                assert_eq!(&bytes[..8], b"testdata");
                                assert_eq!(&bytes[bytes.len() - 8..], b"enddata!");
                            }
                        }
                    }));
                }
                for handle in handles {
                    handle.await.unwrap();
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(30), all)
            .await
            .expect("dual-zone transient wait deadlocked");
        assert_eq!(arena.allocated_transient_pages(), 0);

        let plan = match arena.plan_or_alloc_read(60 * 1024 * 1024).unwrap() {
            ReadAllocPlan::TransientChunks(plan) => plan,
            other => panic!("expected TransientChunks, got {other:?}"),
        };
        assert_eq!(plan.total_len, 60 * 1024 * 1024);
        assert_eq!(plan.max_chunk_len, 8 * 1024 * 1024);
        assert_eq!(plan.num_chunks, 8);
        let ranges: Vec<(usize, usize)> = plan.chunks().collect();
        assert_eq!(ranges.len(), 8);
        for (i, &(off, len)) in ranges.iter().enumerate() {
            assert_eq!(off, i * 8 * 1024 * 1024);
            if i < 7 {
                assert_eq!(len, 8 * 1024 * 1024);
            } else {
                assert_eq!(len, 4 * 1024 * 1024);
            }
        }
        assert_eq!(arena.zc_oversize_bypasses(), 1);

        let mut out = AlignedHeapBytes::new_zeroed(60 * 1024 * 1024);
        for (i, (off, len)) in ranges.into_iter().enumerate() {
            let mut lease = arena.alloc_transient(len).await.unwrap();
            lease.as_mut_slice().fill(i as u8);
            out.write_at(off, lease.as_slice());
        }
        let big = out.into_bytes();
        assert_eq!(big.len(), 60 * 1024 * 1024);
        assert_eq!(big.as_ptr() as usize % 64, 0);
        assert_eq!(big[0], 0);
        assert_eq!(big[60 * 1024 * 1024 - 1], 7);

        drop(full_bytes);
        drop(big);
        assert_eq!(arena.allocated_zc_pages(), 0);
        assert_eq!(arena.allocated_transient_pages(), 0);
        drop(arena);
        assert_eq!(counters.iov_create_calls(), 1);
        assert_eq!(counters.iov_destroy_calls(), 1);
        assert_eq!(counters.live_iovs(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stress_and_lifecycle() {
        let (arena, counters, _sys) = make_arena(16 * 1024 * 1024);
        assert_eq!(arena.zc_bytes(), 12 * 1024 * 1024);
        assert_eq!(arena.transient_bytes(), 4 * 1024 * 1024);
        assert_eq!(arena.transient_max_chunk_bytes(), 2 * 1024 * 1024);

        let tasks = 32usize;
        let per_task = 20_000usize / tasks;
        let all = {
            let arena = Arc::clone(&arena);
            async move {
                let mut handles = Vec::new();
                for tid in 0..tasks {
                    let arena = Arc::clone(&arena);
                    handles.push(tokio::spawn(async move {
                        let mut state: u64 = 0x9E37_79B9_7F4A_7C15u64 ^ (tid as u64 + 1);
                        for _ in 0..per_task {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            let len = ((state % (512 * 1024)) + 1) as usize;
                            match arena.plan_or_alloc_read(len).unwrap() {
                                ReadAllocPlan::ZeroCopy(lease) => {
                                    let bytes = Bytes::from_owner(lease);
                                    assert_eq!(bytes.len(), len);
                                    assert_eq!(bytes.as_ptr() as usize % 64, 0);
                                    let first = bytes[0];
                                    let last = bytes[len - 1];
                                    let _ = first.wrapping_add(last);
                                    drop(bytes);
                                }
                                ReadAllocPlan::TransientChunks(plan) => {
                                    assert_eq!(plan.num_chunks, 1);
                                    let (_, chunk_len) = plan.chunks().next().unwrap();
                                    assert_eq!(chunk_len, len);
                                    let mut lease = arena.alloc_transient(chunk_len).await.unwrap();
                                    lease.as_mut_slice().fill(0x5A);
                                    let bytes = lease.into_bytes_copy();
                                    assert_eq!(bytes.len(), len);
                                    assert_eq!(bytes.as_ptr() as usize % 64, 0);
                                    assert_eq!(bytes[0], 0x5A);
                                    assert_eq!(bytes[len - 1], 0x5A);
                                    drop(bytes);
                                }
                                ReadAllocPlan::Empty => panic!("non-zero len"),
                            }
                        }
                    }));
                }
                for handle in handles {
                    handle.await.unwrap();
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(60), all)
            .await
            .expect("stress test deadlocked");
        assert_eq!(arena.allocated_zc_pages(), 0);
        assert_eq!(arena.allocated_transient_pages(), 0);
        assert_eq!(arena.free_zc_pages(), (12 * 1024 * 1024 / 4096) as u32);
        assert_eq!(
            arena.free_transient_pages(),
            (4 * 1024 * 1024 / 4096) as u32
        );
        drop(arena);
        assert_eq!(counters.iov_create_calls(), 1);
        assert_eq!(counters.iov_destroy_calls(), 1);
        assert_eq!(counters.live_iovs(), 0);

        // Delayed destruction lifecycle: arena survives in a held Bytes.
        let (arena2, counters2, _sys2) = make_arena(16 * 1024 * 1024);
        let lease = arena2.try_alloc_zero_copy(4096).unwrap().unwrap();
        let bytes = Bytes::from_owner(lease);
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            rx.recv().unwrap();
            assert_eq!(bytes.len(), 4096);
            drop(bytes);
        });
        drop(arena2);
        assert_eq!(counters2.iov_destroy_calls(), 0);
        assert_eq!(counters2.live_iovs(), 1);
        tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(counters2.iov_destroy_calls(), 1);
        assert_eq!(counters2.live_iovs(), 0);
    }
}

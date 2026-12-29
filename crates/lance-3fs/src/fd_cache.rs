// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Registered FD cache: LRU + SingleFlight + `(dev, ino, size)` snapshot,
//! dereg-before-close and fork-safe delayed deregistration.

use std::collections::{BTreeMap, HashMap};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hf3fs_usrbio_sys::{HF3FS_REG_FD_NO_DUPFD, SysError, ThreeFsAbiGeneration, UsrBioSys};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::error::ThreeFsError;
use crate::fork_guard::PidGuard;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
}

pub struct RegisteredFile {
    path: PathBuf,
    // Held solely so Drop::drop (dereg_fd) runs before this field closes the fd.
    #[allow(dead_code)]
    file: std::fs::File,
    raw_fd: RawFd,
    identity: FileIdentity,
    usrbio_registered: bool,
    pid_guard: PidGuard,
    sys: Arc<dyn UsrBioSys>,
}

impl std::fmt::Debug for RegisteredFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredFile")
            .field("path", &self.path)
            .field("raw_fd", &self.raw_fd)
            .field("identity", &self.identity)
            .field("usrbio_registered", &self.usrbio_registered)
            .finish_non_exhaustive()
    }
}

impl RegisteredFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn raw_fd(&self) -> RawFd {
        self.raw_fd
    }

    pub fn size(&self) -> u64 {
        self.identity.size
    }

    pub fn identity(&self) -> FileIdentity {
        self.identity
    }

    pub fn is_usrbio_registered(&self) -> bool {
        self.usrbio_registered
    }
}

impl Drop for RegisteredFile {
    fn drop(&mut self) {
        if self.pid_guard.is_owner_process() && self.usrbio_registered {
            // SAFETY: only the owner process deregisters; the File field is
            // dropped after this Drop::drop body, so fd is still open here.
            unsafe { self.sys.dereg_fd(self.raw_fd) };
        }
        // File closes after dereg_fd on owner; a fork child only closes its own
        // fd-table copy (never calls 3FS dereg).
    }
}

#[derive(Debug, Clone)]
enum OpenFailure {
    Io {
        path: PathBuf,
        raw_errno: Option<i32>,
        message: String,
    },
    Sys(SysError),
    Other(String),
    Cancelled,
}

impl OpenFailure {
    fn from_error(err: &ThreeFsError, path: &Path) -> Self {
        match err {
            ThreeFsError::Io { path, source } => OpenFailure::Io {
                path: path.clone(),
                raw_errno: source.raw_os_error(),
                message: source.to_string(),
            },
            ThreeFsError::Sys(e) => OpenFailure::Sys(*e),
            other => OpenFailure::Other(format!("{}: {other}", path.display())),
        }
    }

    fn to_error(&self, path: &Path) -> ThreeFsError {
        match self {
            OpenFailure::Io {
                path,
                raw_errno,
                message,
            } => ThreeFsError::Io {
                path: path.clone(),
                source: match raw_errno {
                    Some(code) => std::io::Error::from_raw_os_error(*code),
                    None => std::io::Error::other(message.clone()),
                },
            },
            OpenFailure::Sys(e) => ThreeFsError::Sys(*e),
            OpenFailure::Other(message) => ThreeFsError::Internal {
                message: message.clone(),
            },
            OpenFailure::Cancelled => ThreeFsError::Internal {
                message: format!("open cancelled for `{}`", path.display()),
            },
        }
    }
}

struct InflightOpen {
    notify: Arc<Notify>,
    outcome: Mutex<Option<Result<(), OpenFailure>>>,
}

impl InflightOpen {
    fn new() -> Self {
        Self {
            notify: Arc::new(Notify::new()),
            outcome: Mutex::new(None),
        }
    }
}

struct CacheState {
    entries: HashMap<PathBuf, (u64, Arc<RegisteredFile>)>,
    lru_order: BTreeMap<u64, PathBuf>,
    next_tick: u64,
    inflight_opens: HashMap<PathBuf, Arc<InflightOpen>>,
}

impl CacheState {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            lru_order: BTreeMap::new(),
            next_tick: 1,
            inflight_opens: HashMap::new(),
        }
    }
}

struct InflightOpenGuard<'a> {
    cache: &'a RegisteredFdCache,
    path: PathBuf,
    flight: Arc<InflightOpen>,
}

impl Drop for InflightOpenGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.cache.state.lock();
        let removed = match st.inflight_opens.get(&self.path) {
            Some(cur) if Arc::ptr_eq(cur, &self.flight) => {
                st.inflight_opens.remove(&self.path);
                true
            }
            _ => false,
        };
        if removed {
            let mut out = self.flight.outcome.lock();
            if out.is_none() {
                *out = Some(Err(OpenFailure::Cancelled));
            }
        }
        drop(st);
        if removed {
            self.flight.notify.notify_waiters();
        }
    }
}

pub struct RegisteredFdCache {
    state: Mutex<CacheState>,
    sys: Arc<dyn UsrBioSys>,
    max_cached_fds: usize,
    pid_guard: PidGuard,
}

impl std::fmt::Debug for RegisteredFdCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let st = self.state.lock();
        f.debug_struct("RegisteredFdCache")
            .field("entries", &st.entries.len())
            .field("inflight_opens", &st.inflight_opens.len())
            .field("max_cached_fds", &self.max_cached_fds)
            .finish_non_exhaustive()
    }
}

impl RegisteredFdCache {
    pub fn new(sys: Arc<dyn UsrBioSys>, max_cached_fds: usize) -> Result<Arc<Self>, ThreeFsError> {
        if max_cached_fds == 0 {
            return Err(ThreeFsError::InvalidConfig {
                key: "threefs_max_cached_fds",
                reason: "must be >= 1".into(),
            });
        }
        Ok(Arc::new(Self {
            state: Mutex::new(CacheState::new()),
            sys,
            max_cached_fds,
            pid_guard: PidGuard::new(),
        }))
    }

    fn open_and_register(
        &self,
        path: &Path,
    ) -> Result<Arc<RegisteredFile>, (ThreeFsError, Option<i32>)> {
        let map_io = |e: std::io::Error| {
            let raw = e.raw_os_error();
            (
                ThreeFsError::Io {
                    path: path.to_path_buf(),
                    source: e,
                },
                raw,
            )
        };
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(path)
            .map_err(map_io)?;
        let raw_fd = file.as_raw_fd();
        let meta = file.metadata().map_err(map_io)?;
        let identity = FileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.len(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        };
        let reg_flags = if self.sys.abi_generation() == ThreeFsAbiGeneration::Vnext {
            HF3FS_REG_FD_NO_DUPFD
        } else {
            0
        };
        if let Err(e) = unsafe { self.sys.reg_fd(raw_fd, reg_flags) } {
            drop(file);
            let errno = match e {
                SysError::Errno(code) => Some(code),
                _ => None,
            };
            return Err((ThreeFsError::Sys(e), errno));
        }
        Ok(Arc::new(RegisteredFile {
            path: path.to_path_buf(),
            file,
            raw_fd,
            identity,
            usrbio_registered: true,
            pid_guard: self.pid_guard,
            sys: Arc::clone(&self.sys),
        }))
    }

    /// Evict up to half of the entries that have no external strong
    /// reference (`Arc::strong_count == 1`), oldest first. Resources are
    /// returned to the caller for dropping outside the state lock.
    fn evict_half(&self) -> Vec<Arc<RegisteredFile>> {
        let mut st = self.state.lock();
        let eligible: Vec<(u64, PathBuf)> = st
            .lru_order
            .iter()
            .filter_map(|(&tick, p)| {
                st.entries
                    .get(p)
                    .filter(|(_, e)| Arc::strong_count(e) == 1)
                    .map(|_| (tick, p.clone()))
            })
            .collect();
        if eligible.is_empty() {
            return Vec::new();
        }
        let take = (eligible.len() / 2).max(1);
        let mut victims = Vec::with_capacity(take);
        for (tick, p) in eligible.into_iter().take(take) {
            st.lru_order.remove(&tick);
            if let Some((_, victim)) = st.entries.remove(&p) {
                victims.push(victim);
            }
        }
        victims
    }

    pub async fn get_or_open(
        &self,
        path: &Path,
        known_size: Option<u64>,
    ) -> Result<Arc<RegisteredFile>, ThreeFsError> {
        self.pid_guard.check_in_owner_process()?;
        enum Next {
            Hit(Arc<RegisteredFile>),
            Wait(Arc<InflightOpen>, std::pin::Pin<Box<OwnedNotified>>),
            Leader(Arc<InflightOpen>),
        }
        loop {
            let mut to_drop: Vec<Arc<RegisteredFile>> = Vec::new();
            let next = {
                let mut st = self.state.lock();
                let mut hit: Option<Arc<RegisteredFile>> = None;
                if let Some((tick, entry)) = st.entries.get(path).map(|(t, e)| (*t, Arc::clone(e)))
                {
                    if known_size.is_none_or(|s| s == entry.size()) {
                        st.lru_order.remove(&tick);
                        let new_tick = st.next_tick;
                        st.next_tick = st.next_tick.wrapping_add(1);
                        if let Some(v) = st.entries.get_mut(path) {
                            v.0 = new_tick;
                        }
                        st.lru_order.insert(new_tick, path.to_path_buf());
                        hit = Some(entry);
                    } else {
                        if let Some((_, old)) = st.entries.remove(path) {
                            to_drop.push(old);
                        }
                        st.lru_order.remove(&tick);
                    }
                }
                if let Some(entry) = hit {
                    Next::Hit(entry)
                } else if let Some(flight) = st.inflight_opens.get(path).cloned() {
                    // Create/enable while holding `state`; Box::pin keeps the
                    // OwnedNotified independently owned after the lock drops.
                    let owned: OwnedNotified = Arc::clone(&flight.notify).notified_owned();
                    let mut notified_fut = Box::pin(owned);
                    notified_fut.as_mut().enable();
                    Next::Wait(flight, notified_fut)
                } else {
                    let flight = Arc::new(InflightOpen::new());
                    st.inflight_opens
                        .insert(path.to_path_buf(), Arc::clone(&flight));
                    Next::Leader(flight)
                }
            };
            drop(to_drop);

            match next {
                Next::Hit(entry) => return Ok(entry),
                Next::Wait(flight, mut notified_fut) => {
                    notified_fut.as_mut().await;
                    let outcome = flight.outcome.lock().clone();
                    match outcome {
                        Some(Ok(())) => continue,
                        Some(Err(failure)) => return Err(failure.to_error(path)),
                        None => continue,
                    }
                }
                Next::Leader(flight) => {
                    let guard = InflightOpenGuard {
                        cache: self,
                        path: path.to_path_buf(),
                        flight: Arc::clone(&flight),
                    };
                    let mut attempt = 0u8;
                    let result = loop {
                        match self.open_and_register(path) {
                            Ok(file) => break Ok(file),
                            Err((err, errno)) => {
                                if attempt == 0
                                    && matches!(errno, Some(libc::EMFILE) | Some(libc::ENFILE))
                                {
                                    attempt += 1;
                                    let victims = self.evict_half();
                                    drop(victims);
                                    continue;
                                }
                                break Err(err);
                            }
                        }
                    };
                    match result {
                        Ok(file) => {
                            let mut victims = Vec::new();
                            {
                                let mut st = self.state.lock();
                                let tick = st.next_tick;
                                st.next_tick = st.next_tick.wrapping_add(1);
                                st.entries
                                    .insert(path.to_path_buf(), (tick, Arc::clone(&file)));
                                st.lru_order.insert(tick, path.to_path_buf());
                                while st.entries.len() > self.max_cached_fds {
                                    let Some((&old_tick, _)) = st.lru_order.iter().next() else {
                                        break;
                                    };
                                    let Some(old_path) = st.lru_order.remove(&old_tick) else {
                                        break;
                                    };
                                    if let Some((_, victim)) = st.entries.remove(&old_path) {
                                        victims.push(victim);
                                    }
                                }
                                *flight.outcome.lock() = Some(Ok(()));
                            }
                            drop(victims);
                            drop(guard);
                            return Ok(file);
                        }
                        Err(err) => {
                            let failure = OpenFailure::from_error(&err, path);
                            *flight.outcome.lock() = Some(Err(failure));
                            drop(guard);
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    pub fn invalidate(&self, path: &Path) -> Option<Arc<RegisteredFile>> {
        let mut st = self.state.lock();
        if let Some((tick, entry)) = st.entries.remove(path) {
            st.lru_order.remove(&tick);
            Some(entry)
        } else {
            None
        }
    }
}

// Keep explicit Send/Sync proofs for the cache internals.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RegisteredFdCache>();
    assert_send_sync::<RegisteredFile>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use hf3fs_usrbio_sys::{CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio};
    use std::io::Write;
    use std::os::unix::ffi::OsStrExt;
    use std::time::Duration;
    use tempfile::NamedTempFile;

    fn setup(
        max_cached: usize,
    ) -> (
        Arc<RegisteredFdCache>,
        Arc<NormalizedUsrBio<MockRawUsrBio>>,
        CountersHandle,
        Arc<MockFaultConfig>,
    ) {
        let faults = Arc::new(MockFaultConfig::new());
        let raw = MockRawUsrBio::with_faults(Arc::clone(&faults));
        let counters = raw.counters();
        let norm = Arc::new(NormalizedUsrBio::new(raw));
        let sys: Arc<dyn UsrBioSys> = norm.clone();
        let cache = RegisteredFdCache::new(sys, max_cached).unwrap();
        (cache, norm, counters, faults)
    }

    fn file_with(len: usize) -> NamedTempFile {
        let mut f = NamedTempFile::new().unwrap();
        let data = vec![0xABu8; len];
        f.write_all(&data).unwrap();
        f.flush().unwrap();
        f
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn singleflight_dedup_and_shared_failure() {
        let (cache, _norm, counters, faults) = setup(64);
        let f = file_with(1024 * 1024);
        let path = f.path().to_path_buf();
        let mut tasks = Vec::new();
        for _ in 0..32 {
            let cache = Arc::clone(&cache);
            let path = path.clone();
            tasks.push(tokio::spawn(async move {
                cache.get_or_open(&path, Some(1024 * 1024)).await
            }));
        }
        for t in tasks {
            let rf = t.await.unwrap().unwrap();
            assert_eq!(rf.size(), 1024 * 1024);
            assert_eq!(rf.path(), path);
        }
        assert_eq!(counters.reg_fd_calls(), 1);
        assert_eq!(counters.live_reg_fds(), 1);

        // One-shot reg_fd failure is broadcast to all waiters.
        faults.fail_next_reg_fd_once(libc::EIO);
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let cache = Arc::clone(&cache);
            let path = path.clone();
            tasks.push(tokio::spawn(async move {
                cache.get_or_open(&path, Some(1024 * 1024)).await
            }));
        }
        // The cached entry already exists so this only succeeds without reg.
        for t in tasks {
            assert!(t.await.unwrap().is_ok());
        }

        // FIFO blocks the leader's open() so all followers register their
        // wait before the one-shot EIO failure is broadcast.
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("sf-fifo");
        {
            let cpath = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
            let rc = unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo failed");
        }
        faults.fail_next_reg_fd_once(libc::EIO);
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let cache = Arc::clone(&cache);
            let fifo = fifo.clone();
            tasks.push(tokio::spawn(
                async move { cache.get_or_open(&fifo, None).await },
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let fifo_for_writer = fifo.clone();
        let writer = std::thread::spawn(move || {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(&fifo_for_writer)
                .unwrap();
            std::thread::sleep(Duration::from_millis(100));
            drop(f);
        });
        for t in tasks {
            let err = t.await.unwrap().expect_err("all waiters should see EIO");
            match err {
                ThreeFsError::Sys(SysError::Errno(code)) => assert_eq!(code, libc::EIO),
                other => panic!("unexpected error {other:?}"),
            }
        }
        writer.join().unwrap();
        // Guard cleared and fault consumed: next call succeeds.
        let f2 = file_with(4096);
        let path2 = f2.path().to_path_buf();
        let rf = cache.get_or_open(&path2, None).await.unwrap();
        assert_eq!(rf.size(), 4096);
        assert_eq!(counters.live_reg_fds(), 2);

        // Nonexistent path: all waiters get Io ENOENT and no stuck inflight.
        let missing = path2.with_extension("missing");
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let cache = Arc::clone(&cache);
            let missing = missing.clone();
            tasks.push(tokio::spawn(async move {
                cache.get_or_open(&missing, None).await
            }));
        }
        for t in tasks {
            let err = t.await.unwrap().expect_err("missing path must fail");
            match err {
                ThreeFsError::Io { source, .. } => {
                    assert_eq!(source.raw_os_error(), Some(libc::ENOENT));
                }
                other => panic!("unexpected error {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn lru_eviction_and_delayed_dereg() {
        let (cache, _norm, counters, _faults) = setup(8);
        let files: Vec<NamedTempFile> = (0..12).map(|_| file_with(4096)).collect();
        let first = cache.get_or_open(files[0].path(), None).await.unwrap();
        for f in files.iter().skip(1) {
            cache.get_or_open(f.path(), None).await.unwrap();
        }
        // 8 cache entries + externally held #1, #2..#4 evicted and deregistered.
        assert_eq!(counters.live_reg_fds(), 9);
        assert_eq!(counters.dereg_fd_calls(), 3);
        drop(first);
        assert_eq!(counters.live_reg_fds(), 8);
        for f in &files[4..] {
            let _ = cache.invalidate(f.path());
        }
        // Invalidate removed last 8 entries; dropping returned Arcs happens here.
        assert_eq!(counters.live_reg_fds(), 0);
    }

    #[tokio::test]
    async fn emfile_eviction_retry_and_known_size() {
        let (cache, _norm, counters, faults) = setup(8);
        let files: Vec<NamedTempFile> = (0..8).map(|_| file_with(4096)).collect();
        for f in &files {
            cache.get_or_open(f.path(), None).await.unwrap();
        }
        assert_eq!(counters.live_reg_fds(), 8);
        let f9 = file_with(4096);
        faults.fail_next_reg_fd_once(libc::EMFILE);
        let rf9 = cache.get_or_open(f9.path(), None).await.unwrap();
        assert_eq!(rf9.size(), 4096);
        // 4 oldest strong_count==1 entries evicted, then #9 inserted: 8-4+1=5.
        assert_eq!(counters.dereg_fd_calls(), 4);
        assert_eq!(counters.live_reg_fds(), 5);

        // known_size mismatch invalidates and reopens.
        let f = files[6].path().to_path_buf();
        let rf_old = cache.get_or_open(&f, Some(4096)).await.unwrap();
        assert_eq!(rf_old.size(), 4096);
        // Grow file in place to 8192 bytes.
        {
            let mut fh = std::fs::OpenOptions::new().append(true).open(&f).unwrap();
            fh.write_all(&vec![0u8; 4096]).unwrap();
        }
        let rf_new = cache.get_or_open(&f, Some(8192)).await.unwrap();
        assert_eq!(rf_new.size(), 8192);
    }

    #[tokio::test]
    async fn invalidate_returns_arc_and_lru_bounded() {
        let (cache, _norm, counters, _faults) = setup(8);
        let f = file_with(16);
        let rf = cache.get_or_open(f.path(), None).await.unwrap();
        let old = cache.invalidate(f.path()).unwrap();
        assert_eq!(counters.live_reg_fds(), 1);
        drop(old);
        assert_eq!(counters.live_reg_fds(), 1);
        drop(rf);
        assert_eq!(counters.live_reg_fds(), 0);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

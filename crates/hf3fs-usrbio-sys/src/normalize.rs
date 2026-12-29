// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Normalized (`UsrBioSys`) layer built on top of [`RawUsrBio`].
//!
//! All heterogeneous C return-code conventions, the C++-exception-prone
//! `extract_mount_point` wrapper and the `EINTR` retry loop live here so that
//! both the real `dlopen` backend and the mock backend exercise the exact same
//! code paths.

use std::ffi::{CStr, CString, c_char, c_int};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::raw::{
    HF3FS_IOC_GET_MAGIC_NUM, HF3FS_SUPER_MAGIC, Hf3fsCqe, Hf3fsIor, Hf3fsIov, RawUsrBio,
    ThreeFsAbiGeneration,
};

/// Error returned by the normalized USRBIO layer. `Errno` always carries a
/// positive POSIX errno value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SysError {
    #[error("3FS USRBIO errno {0}")]
    Errno(i32),
    #[error("path is not on a mounted 3FS filesystem")]
    NotOn3fs,
    #[error("invalid path containing interior NUL byte")]
    InvalidPath,
}

pub type SysResult<T> = Result<T, SysError>;

/// Parsed 3FS mount record: `(mount_point_bytes, major_minor_dev)`.
pub type MountRecord = (Vec<u8>, Option<(u32, u32)>);

/// Normalized, object-safe USRBIO interface used by business code.
///
/// # Safety
///
/// Methods taking raw pointers require the caller to uphold the
/// `hf3fs_usrbio.h` pointer-lifetime and alignment contracts.
#[allow(clippy::missing_safety_doc)]
pub trait UsrBioSys: Send + Sync + std::fmt::Debug + 'static {
    /// 3FS USRBIO ABI generation behind this backend.
    fn abi_generation(&self) -> ThreeFsAbiGeneration {
        ThreeFsAbiGeneration::Main
    }

    /// Bytes of shared memory required for an ioring with `entries` slots
    /// (`hf3fs_ior_size` when the loaded library exports it).
    fn ior_size(&self, entries: i32) -> usize;

    fn is_hf3fs(&self, fd: RawFd) -> bool;

    /// Production entry point: pure-Rust mount resolution (`HF3FS_IOC_GET_MAGIC_NUM`
    /// ioctl with `fstatfs` fallback + `/proc/self/mountinfo`), never invokes the
    /// C++-throwing C helper.
    fn resolve_mount_point(&self, path: &Path) -> SysResult<PathBuf>;

    unsafe fn reg_fd(&self, fd: RawFd, flags: u64) -> SysResult<()>;
    unsafe fn dereg_fd(&self, fd: RawFd);

    unsafe fn iov_create(
        &self,
        iov: *mut Hf3fsIov,
        mount: &CStr,
        size: usize,
        block_size: usize,
        numa: i32,
    ) -> SysResult<()>;

    unsafe fn iov_destroy(&self, iov: *mut Hf3fsIov);

    #[allow(clippy::too_many_arguments)]
    unsafe fn ior_create4(
        &self,
        ior: *mut Hf3fsIor,
        mount: &CStr,
        entries: i32,
        for_read: bool,
        io_depth: i32,
        timeout_ms: i32,
        numa: i32,
        flags: u64,
    ) -> SysResult<()>;

    unsafe fn ior_destroy(&self, ior: *mut Hf3fsIor);

    #[allow(clippy::too_many_arguments)]
    unsafe fn prep_io(
        &self,
        ior: *const Hf3fsIor,
        iov: *const Hf3fsIov,
        read: bool,
        ptr: *mut u8,
        fd: RawFd,
        off: usize,
        len: u64,
        userdata: usize,
    ) -> SysResult<i32>;

    unsafe fn submit_ios(&self, ior: *const Hf3fsIor) -> SysResult<()>;

    unsafe fn wait_for_ios(
        &self,
        ior: *const Hf3fsIor,
        cqes: &mut [Hf3fsCqe],
        min_results: i32,
        abs_timeout: Option<&libc::timespec>,
    ) -> SysResult<usize>;
}

#[inline]
fn errno_from_neg(rc: c_int) -> SysError {
    if rc == i32::MIN {
        SysError::Errno(libc::EIO)
    } else {
        SysError::Errno(-rc)
    }
}

/// `hf3fs_reg_fd`: `<= 0` success (returns `-dup_fd` or `0`), `> 0` errno.
pub fn normalize_reg_fd(rc: c_int) -> SysResult<()> {
    if rc <= 0 {
        Ok(())
    } else {
        Err(SysError::Errno(rc))
    }
}

/// `hf3fs_prep_io`: `>= 0` slot index, `< 0` is `-errno`.
pub fn normalize_prep_io(rc: c_int) -> SysResult<i32> {
    if rc >= 0 {
        Ok(rc)
    } else {
        Err(errno_from_neg(rc))
    }
}

/// `0` success, `< 0` is `-errno` (defensively treat any positive as errno).
pub fn normalize_zero_success(rc: c_int) -> SysResult<()> {
    if rc == 0 {
        Ok(())
    } else if rc < 0 {
        Err(errno_from_neg(rc))
    } else {
        Err(SysError::Errno(rc))
    }
}

/// Slight convenience wrapper over any [`RawUsrBio`].
#[derive(Debug)]
pub struct NormalizedUsrBio<R: RawUsrBio> {
    raw: R,
}

impl<R: RawUsrBio> NormalizedUsrBio<R> {
    pub fn new(raw: R) -> Self {
        Self { raw }
    }

    pub fn raw(&self) -> &R {
        &self.raw
    }

    pub fn into_raw(self) -> R {
        self.raw
    }

    /// C-symbol compatibility wrapper around `hf3fs_extract_mount_point`.
    /// Only used for calibration / tests; production code uses
    /// [`resolve_3fs_mount_point`].
    pub fn extract_mount_point_via_raw(&self, path: &Path) -> SysResult<PathBuf> {
        // Canonicalize first so the C function never sees a non-existent path.
        let canonical = std::fs::canonicalize(path).map_err(io_errno)?;
        let c_path =
            CString::new(canonical.as_os_str().as_bytes()).map_err(|_| SysError::InvalidPath)?;

        let mut cap: usize = 256;
        let mut buf: Vec<c_char> = vec![0; cap];
        for _ in 0..16 {
            let rc = unsafe {
                self.raw
                    .raw_extract_mount_point(buf.as_mut_ptr(), cap as c_int, c_path.as_ptr())
            };
            if rc == -1 {
                return Err(SysError::NotOn3fs);
            }
            if rc < -1 {
                return Err(errno_from_neg(rc));
            }
            if rc == 0 {
                return Err(SysError::NotOn3fs);
            }
            let need = rc as usize;
            if need > cap {
                // Guard against pathological lengths / infinite growth.
                if need > (1 << 20) {
                    return Err(SysError::Errno(libc::ENAMETOOLONG));
                }
                cap = need;
                buf = vec![0; cap];
                continue;
            }
            // SAFETY: the C call succeeded with `need <= cap`; the C library
            // writes a NUL-terminated mount point when `mp.len() < size`.
            let cs = unsafe { CStr::from_ptr(buf.as_ptr()) };
            return Ok(PathBuf::from(std::ffi::OsString::from_vec(
                cs.to_bytes().to_vec(),
            )));
        }
        Err(SysError::Errno(libc::ENAMETOOLONG))
    }
}

impl<R: RawUsrBio> UsrBioSys for NormalizedUsrBio<R> {
    fn abi_generation(&self) -> ThreeFsAbiGeneration {
        self.raw.abi_generation()
    }

    fn ior_size(&self, entries: i32) -> usize {
        self.raw.ior_size(entries)
    }

    fn is_hf3fs(&self, fd: RawFd) -> bool {
        unsafe { self.raw.raw_is_hf3fs(fd) }
    }

    fn resolve_mount_point(&self, path: &Path) -> SysResult<PathBuf> {
        resolve_3fs_mount_point(path)
    }

    unsafe fn reg_fd(&self, fd: RawFd, flags: u64) -> SysResult<()> {
        normalize_reg_fd(unsafe { self.raw.raw_reg_fd(fd, flags) })
    }

    unsafe fn dereg_fd(&self, fd: RawFd) {
        unsafe { self.raw.raw_dereg_fd(fd) };
    }

    unsafe fn iov_create(
        &self,
        iov: *mut Hf3fsIov,
        mount: &CStr,
        size: usize,
        block_size: usize,
        numa: i32,
    ) -> SysResult<()> {
        let rc = unsafe {
            self.raw
                .raw_iovcreate(iov, mount.as_ptr(), size, block_size, numa)
        };
        normalize_zero_success(rc)
    }

    unsafe fn iov_destroy(&self, iov: *mut Hf3fsIov) {
        unsafe { self.raw.raw_iovdestroy(iov) };
    }

    unsafe fn ior_create4(
        &self,
        ior: *mut Hf3fsIor,
        mount: &CStr,
        entries: i32,
        for_read: bool,
        io_depth: i32,
        timeout_ms: i32,
        numa: i32,
        flags: u64,
    ) -> SysResult<()> {
        let rc = unsafe {
            self.raw.raw_iorcreate4(
                ior,
                mount.as_ptr(),
                entries,
                for_read,
                io_depth,
                timeout_ms,
                numa,
                flags,
            )
        };
        normalize_zero_success(rc)
    }

    unsafe fn ior_destroy(&self, ior: *mut Hf3fsIor) {
        unsafe { self.raw.raw_iordestroy(ior) };
    }

    unsafe fn prep_io(
        &self,
        ior: *const Hf3fsIor,
        iov: *const Hf3fsIov,
        read: bool,
        ptr: *mut u8,
        fd: RawFd,
        off: usize,
        len: u64,
        userdata: usize,
    ) -> SysResult<i32> {
        let rc = unsafe {
            self.raw.raw_prep_io(
                ior,
                iov,
                read,
                ptr.cast::<std::ffi::c_void>(),
                fd,
                off,
                len,
                userdata as *const std::ffi::c_void,
            )
        };
        normalize_prep_io(rc)
    }

    unsafe fn submit_ios(&self, ior: *const Hf3fsIor) -> SysResult<()> {
        let rc = unsafe { self.raw.raw_submit_ios(ior) };
        normalize_zero_success(rc)
    }

    unsafe fn wait_for_ios(
        &self,
        ior: *const Hf3fsIor,
        cqes: &mut [Hf3fsCqe],
        min_results: i32,
        abs_timeout: Option<&libc::timespec>,
    ) -> SysResult<usize> {
        if cqes.is_empty() {
            return Err(SysError::Errno(libc::EINVAL));
        }
        let max_cqe = i32::try_from(cqes.len()).map_err(|_| SysError::Errno(libc::EINVAL))?;
        if min_results > max_cqe {
            return Err(SysError::Errno(libc::EINVAL));
        }
        let timeout_ptr = abs_timeout.map_or(std::ptr::null(), |t| t as *const _);
        loop {
            let rc = unsafe {
                self.raw
                    .raw_wait_for_ios(ior, cqes.as_mut_ptr(), max_cqe, min_results, timeout_ptr)
            };
            if rc == -libc::EINTR {
                // Real UsrbIo.cc swallows EINTR internally, but keep the
                // defensive retry with the original abs_timeout preserved.
                continue;
            }
            if rc >= 0 {
                let n = rc as usize;
                if n > cqes.len() {
                    return Err(SysError::Errno(libc::EIO));
                }
                return Ok(n);
            }
            return Err(errno_from_neg(rc));
        }
    }
}

fn io_errno(e: std::io::Error) -> SysError {
    SysError::Errno(e.raw_os_error().unwrap_or(libc::EIO))
}

/// Open `path` or its nearest existing ancestor read-only with O_CLOEXEC,
/// returning the opened file and the path that was actually opened.
fn open_for_fstat(path: &Path) -> SysResult<(std::fs::File, PathBuf)> {
    let mut current = Some(path);
    loop {
        let Some(candidate) = current else {
            return Err(SysError::Errno(libc::ENOENT));
        };
        match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(candidate)
        {
            Ok(file) => return Ok((file, candidate.to_path_buf())),
            Err(e) => {
                let errno = e.raw_os_error().unwrap_or(libc::EIO);
                if errno == libc::ENOENT {
                    current = candidate.parent();
                    if current.is_none() {
                        return Err(SysError::Errno(errno));
                    }
                } else {
                    return Err(SysError::Errno(errno));
                }
            }
        }
    }
}

/// Returns true when `fd` is on a 3FS FUSE mount. Tries the 3FS-specific
/// `HF3FS_IOC_GET_MAGIC_NUM` ioctl first (what `hf3fs_is_hf3fs` uses in both
/// `main` and `vnext`), then falls back to `fstatfs` magic for compatibility
/// with older/test mounts. Real Linux FUSE mounts report `FUSE_SUPER_MAGIC`
/// (0x65735546) via `fstatfs`, not `HF3FS_SUPER_MAGIC`.
pub(crate) fn fd_is_hf3fs(fd: c_int) -> bool {
    let mut magic: u32 = 0;
    let rc = unsafe { libc::ioctl(fd, HF3FS_IOC_GET_MAGIC_NUM, &mut magic) };
    if rc == 0 && magic == HF3FS_SUPER_MAGIC as u32 {
        return true;
    }
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstatfs(fd, &mut st) };
    rc == 0 && st.f_type as i64 == HF3FS_SUPER_MAGIC
}

/// Pure-Rust production mount point resolution: verify 3FS magic on an
/// opened fd, canonicalize, then find the longest matching 3FS mount in
/// `/proc/self/mountinfo`.
pub fn resolve_3fs_mount_point(path: &Path) -> SysResult<PathBuf> {
    let (file, opened_path) = open_for_fstat(path)?;
    let fd = file.as_raw_fd();

    if !fd_is_hf3fs(fd) {
        return Err(SysError::NotOn3fs);
    }

    let canonical = std::fs::canonicalize(&opened_path).map_err(io_errno)?;
    let mountinfo = std::fs::read("/proc/self/mountinfo").map_err(io_errno)?;
    let mounts = parse_hf3fs_mount_points(&mountinfo);
    let canonical_bytes = canonical.as_os_str().as_bytes();
    let found =
        find_longest_mount_prefix(&mounts, canonical_bytes, None).ok_or(SysError::NotOn3fs)?;
    Ok(PathBuf::from(std::ffi::OsString::from_vec(found)))
}

/// Decode octal escapes (`\040` etc.) used by `/proc/self/mountinfo` fields.
pub fn unescape_mountinfo_field(field: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut i = 0;
    while i < field.len() {
        if field[i] == b'\\' && i + 3 < field.len() {
            let mut val: u8 = 0;
            let mut all_octal = true;
            for j in 0..3 {
                let b = field[i + 1 + j];
                if !(b'0'..=b'7').contains(&b) {
                    all_octal = false;
                    break;
                }
                val = val.wrapping_mul(8).wrapping_add(b - b'0');
            }
            if all_octal {
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(field[i]);
        i += 1;
    }
    out
}

fn parse_dev(field: &[u8]) -> Option<(u32, u32)> {
    let s = std::str::from_utf8(field).ok()?;
    let (major, minor) = s.split_once(':')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Parse `/proc/self/mountinfo` content into `(mount_point_bytes, dev)` pairs
/// for `fuse.hf3fs` mounts. Handles `3fs-virt` sub-mounts (uses their parent).
pub fn parse_hf3fs_mount_points(mountinfo: &[u8]) -> Vec<MountRecord> {
    let mut result = Vec::new();
    for line in mountinfo.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&[u8]> = line
            .split(|&b| b == b' ' || b == b'\t')
            .filter(|f| !f.is_empty())
            .collect();
        // Required fields before optional tags: mount_id, parent_id,
        // major:minor, root, mount_point, mount_options (indices 0..=5).
        if fields.len() < 7 {
            continue;
        }
        // Optional tag/value fields start at index 6 and are terminated by a
        // standalone "-" separator. Do NOT use fields[len - 3]: if a FUSE mount
        // has an empty source, whitespace splitting collapses the empty column
        // and the trailing count shrinks.
        let Some(sep_idx) = fields
            .iter()
            .enumerate()
            .skip(6)
            .find_map(|(i, f)| (f.len() == 1 && f[0] == b'-').then_some(i))
        else {
            continue;
        };
        match fields.get(sep_idx + 1) {
            Some(fstype) if *fstype == b"fuse.hf3fs" => {}
            _ => continue,
        }
        let dev = parse_dev(fields[2]);
        let mut mp = unescape_mountinfo_field(fields[4]);
        if mp.ends_with(b"/3fs-virt") {
            let parent_len = mp.len().saturating_sub(b"/3fs-virt".len());
            if parent_len == 0 {
                mp = b"/".to_vec();
            } else {
                mp.truncate(parent_len);
                if mp.is_empty() {
                    mp.push(b'/');
                }
            }
        }
        // Normalize trailing slashes except for root.
        while mp.len() > 1 && mp.ends_with(b"/") {
            mp.pop();
        }
        result.push((mp, dev));
    }
    result
}

fn path_has_prefix(path: &[u8], mount_point: &[u8]) -> bool {
    if mount_point == b"/" {
        return path.starts_with(b"/");
    }
    if !path.starts_with(mount_point) {
        return false;
    }
    path.len() == mount_point.len() || path.get(mount_point.len()) == Some(&b'/')
}

/// Longest-prefix match of `canonical_path` among the parsed 3FS mounts.
pub fn find_longest_mount_prefix(
    mounts: &[MountRecord],
    canonical_path: &[u8],
    expected_dev: Option<(u32, u32)>,
) -> Option<Vec<u8>> {
    let mut best: Option<&Vec<u8>> = None;
    for (mp, dev) in mounts {
        if let (Some(exp), Some(d)) = (expected_dev, dev)
            && *d != exp
        {
            continue;
        }
        if path_has_prefix(canonical_path, mp) && best.is_none_or(|b| mp.len() > b.len()) {
            best = Some(mp);
        }
    }
    best.cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::RawUsrBio;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct SpyState {
        reg_rc: AtomicI32,
        prep_rc: AtomicI32,
        wait_rcs: Mutex<Vec<i32>>,
        wait_timeout_ptrs: Mutex<Vec<usize>>,
        extract_calls: AtomicUsize,
        extract_first_need: AtomicI32,
        extract_mount: Mutex<Vec<u8>>,
        is_hf3fs_rc: AtomicBool,
    }

    #[derive(Debug)]
    struct SpyRawUsrBio {
        state: SpyState,
    }

    impl SpyRawUsrBio {
        fn new() -> Self {
            Self {
                state: SpyState {
                    reg_rc: AtomicI32::new(0),
                    prep_rc: AtomicI32::new(0),
                    wait_rcs: Mutex::new(Vec::new()),
                    wait_timeout_ptrs: Mutex::new(Vec::new()),
                    extract_calls: AtomicUsize::new(0),
                    extract_first_need: AtomicI32::new(0),
                    extract_mount: Mutex::new(b"/mock/3fs".to_vec()),
                    is_hf3fs_rc: AtomicBool::new(true),
                },
            }
        }
    }

    impl RawUsrBio for SpyRawUsrBio {
        unsafe fn raw_is_hf3fs(&self, _fd: c_int) -> bool {
            self.state.is_hf3fs_rc.load(Ordering::SeqCst)
        }

        unsafe fn raw_extract_mount_point(
            &self,
            buf: *mut c_char,
            size: c_int,
            _path: *const c_char,
        ) -> c_int {
            self.state.extract_calls.fetch_add(1, Ordering::SeqCst);
            let mp = self.state.extract_mount.lock().unwrap().clone();
            if mp.is_empty() {
                return -1;
            }
            let need = mp.len() as i32 + 1;
            let first = self.state.extract_first_need.load(Ordering::SeqCst);
            if first > 0 && size < first {
                return first;
            }
            if (mp.len() as c_int) < size {
                for (i, b) in mp.iter().enumerate() {
                    unsafe { *buf.add(i) = *b as c_char };
                }
                unsafe { *buf.add(mp.len()) = 0 };
            }
            need
        }

        unsafe fn raw_reg_fd(&self, _fd: c_int, _flags: u64) -> c_int {
            self.state.reg_rc.load(Ordering::SeqCst)
        }

        unsafe fn raw_dereg_fd(&self, _fd: c_int) {}

        unsafe fn raw_iovcreate(
            &self,
            _iov: *mut Hf3fsIov,
            _mp: *const c_char,
            _size: usize,
            _block_size: usize,
            _numa: c_int,
        ) -> c_int {
            0
        }

        unsafe fn raw_iovdestroy(&self, _iov: *mut Hf3fsIov) {}

        unsafe fn raw_iorcreate4(
            &self,
            _ior: *mut Hf3fsIor,
            _mp: *const c_char,
            _entries: c_int,
            _for_read: bool,
            _io_depth: c_int,
            _timeout: c_int,
            _numa: c_int,
            _flags: u64,
        ) -> c_int {
            0
        }

        unsafe fn raw_iordestroy(&self, _ior: *mut Hf3fsIor) {}

        unsafe fn raw_prep_io(
            &self,
            _ior: *const Hf3fsIor,
            _iov: *const Hf3fsIov,
            _read: bool,
            _ptr: *mut std::ffi::c_void,
            _fd: c_int,
            _off: usize,
            _len: u64,
            _userdata: *const std::ffi::c_void,
        ) -> c_int {
            self.state.prep_rc.load(Ordering::SeqCst)
        }

        unsafe fn raw_submit_ios(&self, _ior: *const Hf3fsIor) -> c_int {
            0
        }

        unsafe fn raw_wait_for_ios(
            &self,
            _ior: *const Hf3fsIor,
            _cqes: *mut Hf3fsCqe,
            _max_cqe: c_int,
            _min_results: c_int,
            abs_timeout: *const libc::timespec,
        ) -> c_int {
            self.state
                .wait_timeout_ptrs
                .lock()
                .unwrap()
                .push(abs_timeout as usize);
            let mut rcs = self.state.wait_rcs.lock().unwrap();
            if rcs.is_empty() { 0 } else { rcs.remove(0) }
        }
    }

    #[test]
    fn layout_sizes_and_offsets() {
        use std::mem::{offset_of, size_of};
        assert_eq!(size_of::<Hf3fsIov>(), 312);
        assert_eq!(offset_of!(Hf3fsIov, base), 0);
        assert_eq!(offset_of!(Hf3fsIov, iovh), 8);
        assert_eq!(offset_of!(Hf3fsIov, id), 16);
        assert_eq!(offset_of!(Hf3fsIov, mount_point), 32);
        assert_eq!(offset_of!(Hf3fsIov, size), 288);
        assert_eq!(offset_of!(Hf3fsIov, block_size), 296);
        assert_eq!(offset_of!(Hf3fsIov, numa), 304);

        assert_eq!(size_of::<Hf3fsIor>(), 600);
        assert_eq!(offset_of!(Hf3fsIor, iov), 0);
        assert_eq!(offset_of!(Hf3fsIor, iorh), 312);
        assert_eq!(offset_of!(Hf3fsIor, mount_point), 320);
        assert_eq!(offset_of!(Hf3fsIor, for_read), 576);
        assert_eq!(offset_of!(Hf3fsIor, io_depth), 580);
        assert_eq!(offset_of!(Hf3fsIor, priority), 584);
        assert_eq!(offset_of!(Hf3fsIor, timeout), 588);
        assert_eq!(offset_of!(Hf3fsIor, flags), 592);

        assert_eq!(size_of::<Hf3fsCqe>(), 24);
        assert_eq!(offset_of!(Hf3fsCqe, index), 0);
        assert_eq!(offset_of!(Hf3fsCqe, reserved), 4);
        assert_eq!(offset_of!(Hf3fsCqe, result), 8);
        assert_eq!(offset_of!(Hf3fsCqe, userdata), 16);
    }

    #[test]
    fn normalization_rules() {
        assert!(normalize_reg_fd(0).is_ok());
        assert!(normalize_reg_fd(-18).is_ok());
        assert_eq!(normalize_reg_fd(22), Err(SysError::Errno(22)));

        assert_eq!(normalize_prep_io(0), Ok(0));
        assert_eq!(normalize_prep_io(2047), Ok(2047));
        assert_eq!(normalize_prep_io(-11), Err(SysError::Errno(libc::EAGAIN)));

        assert!(normalize_zero_success(0).is_ok());
        assert_eq!(
            normalize_zero_success(-22),
            Err(SysError::Errno(libc::EINVAL))
        );
    }

    #[test]
    fn spy_normalized_paths() {
        let spy = SpyRawUsrBio::new();
        spy.state.reg_rc.store(22, Ordering::SeqCst);
        let norm = NormalizedUsrBio::new(spy);
        assert_eq!(
            unsafe { norm.reg_fd(3, 0) },
            Err(SysError::Errno(libc::EINVAL))
        );
        norm.raw().state.reg_rc.store(-18, Ordering::SeqCst);
        assert!(unsafe { norm.reg_fd(3, 0) }.is_ok());
        norm.raw().state.reg_rc.store(0, Ordering::SeqCst);
        assert!(unsafe { norm.reg_fd(3, 0) }.is_ok());

        // prep_io
        let ior = Hf3fsIor::zeroed();
        let iov = Hf3fsIov::zeroed();
        norm.raw().state.prep_rc.store(-11, Ordering::SeqCst);
        let err = unsafe { norm.prep_io(&ior, &iov, true, std::ptr::null_mut(), 3, 0, 1, 1) };
        assert_eq!(err, Err(SysError::Errno(libc::EAGAIN)));
        // Normalization tests run through spy in integration-free unit test.
    }

    #[test]
    fn wait_retries_eintr_and_preserves_abs_timeout() {
        let spy = SpyRawUsrBio::new();
        spy.state.wait_rcs.lock().unwrap().extend([-libc::EINTR, 1]);
        let norm = NormalizedUsrBio::new(spy);
        let ior = Hf3fsIor::zeroed();
        let mut cqes = [Hf3fsCqe::zeroed(); 4];
        let deadline = libc::timespec {
            tv_sec: 123,
            tv_nsec: 456,
        };
        let n = unsafe { norm.wait_for_ios(&ior, &mut cqes, 2, Some(&deadline)) }.unwrap();
        assert_eq!(n, 1);
        let ptrs = norm.raw().state.wait_timeout_ptrs.lock().unwrap();
        assert_eq!(ptrs.len(), 2);
        assert_eq!(ptrs[0], ptrs[1]);
        assert_ne!(ptrs[0], 0);

        let err = unsafe { norm.wait_for_ios(&ior, &mut [], 1, None) };
        assert_eq!(err, Err(SysError::Errno(libc::EINVAL)));
    }

    #[test]
    fn extract_mount_point_expands_buffer_and_maps_not_on_3fs() {
        let spy = SpyRawUsrBio::new();
        spy.state.extract_first_need.store(300, Ordering::SeqCst);
        *spy.state.extract_mount.lock().unwrap() = vec![b'a'; 299];
        let norm = NormalizedUsrBio::new(spy);
        let canonical_dir = std::fs::canonicalize(".").unwrap();
        let mp = norm.extract_mount_point_via_raw(&canonical_dir).unwrap();
        assert_eq!(mp.as_os_str().as_bytes().len(), 299);
        assert_eq!(norm.raw().state.extract_calls.load(Ordering::SeqCst), 2);

        // -1 maps to NotOn3fs (not EPERM)
        let spy2 = SpyRawUsrBio::new();
        spy2.state.extract_mount.lock().unwrap().clear();
        let norm2 = NormalizedUsrBio::new(spy2);
        let err = norm2.extract_mount_point_via_raw(&canonical_dir);
        assert_eq!(err, Err(SysError::NotOn3fs));
    }

    #[test]
    fn extract_mount_point_nonexistent_skips_raw() {
        let spy = SpyRawUsrBio::new();
        let norm = NormalizedUsrBio::new(spy);
        let missing = std::path::PathBuf::from("/definitely/not/a/real/path/for/lance-3fs-test");
        let err = norm.extract_mount_point_via_raw(&missing);
        assert_eq!(err, Err(SysError::Errno(libc::ENOENT)));
        assert_eq!(norm.raw().state.extract_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn resolve_nonexistent_subpath_is_not_on_3fs_not_enoent() {
        let missing = std::env::temp_dir().join(format!(
            "lance-3fs-nonexistent-{}-subdir/child",
            std::process::id()
        ));
        let (_, opened) = open_for_fstat(&missing).unwrap();
        assert!(opened.exists());
        assert_eq!(resolve_3fs_mount_point(&missing), Err(SysError::NotOn3fs));
    }

    #[test]
    fn mountinfo_parser_handles_escapes_prefixes_and_virt() {
        let mountinfo = br#"
123 1 0:42 / /mnt/3fs rw,relatime - fuse.hf3fs hf3fs rw
124 1 0:43 / /mnt/other rw,relatime - ext4 /dev/sda1 rw
125 1 0:44 / /mnt/with\040space rw - fuse.hf3fs hf3fs rw
126 1 0:45 / /mnt/3fs/3fs-virt rw - fuse.hf3fs hf3fs rw
"#;
        let mounts = parse_hf3fs_mount_points(mountinfo);
        assert_eq!(mounts.len(), 3);
        assert_eq!(mounts[0].0, b"/mnt/3fs".to_vec());
        assert_eq!(mounts[0].1, Some((0, 42)));
        assert_eq!(mounts[1].0, b"/mnt/with space".to_vec());
        assert_eq!(mounts[2].0, b"/mnt/3fs".to_vec());

        let found = find_longest_mount_prefix(&mounts, b"/mnt/with space/a/b", None).unwrap();
        assert_eq!(found, b"/mnt/with space".to_vec());
        assert!(find_longest_mount_prefix(&mounts, b"/mnt/3fs2/a", None).is_none());

        let found_dev =
            find_longest_mount_prefix(&mounts, b"/mnt/3fs/file", Some((0, 45))).unwrap();
        assert_eq!(found_dev, b"/mnt/3fs".to_vec());
    }

    #[test]
    fn mountinfo_parser_handles_empty_source_and_no_optional_fields() {
        // Empty mount source collapses on whitespace split: "- fuse.hf3fs rw"
        // has only two fields after the separator.
        let mountinfo = br#"
101 1 0:50 / /mnt/empty-src rw shared:1 - fuse.hf3fs  rw
102 1 0:51 / /mnt/noopt rw - fuse.hf3fs rw
103 1 0:52 / /mnt/other-opt rw master:2 shared:3 - fuse.hf3fs source rw
"#;
        let mounts = parse_hf3fs_mount_points(mountinfo);
        assert_eq!(mounts.len(), 3);
        assert_eq!(mounts[0].0, b"/mnt/empty-src".to_vec());
        assert_eq!(mounts[0].1, Some((0, 50)));
        assert_eq!(mounts[1].0, b"/mnt/noopt".to_vec());
        assert_eq!(mounts[2].0, b"/mnt/other-opt".to_vec());

        // Boundary check: /mnt/3fs must not match /mnt/3fs_bak/...
        let mounts2 = parse_hf3fs_mount_points(b"1 1 0:42 / /mnt/3fs rw - fuse.hf3fs hf3fs rw\n");
        assert!(find_longest_mount_prefix(&mounts2, b"/mnt/3fs_bak/data", None).is_none());
        assert_eq!(
            find_longest_mount_prefix(&mounts2, b"/mnt/3fs/data", None).unwrap(),
            b"/mnt/3fs".to_vec()
        );
    }

    #[test]
    fn unescape_mountinfo_octal() {
        assert_eq!(unescape_mountinfo_field(b"a\\040b\\011c"), b"a b\tc");
        assert_eq!(unescape_mountinfo_field(b"\\134"), b"\\");
        assert_eq!(unescape_mountinfo_field(b"plain"), b"plain");
    }
}

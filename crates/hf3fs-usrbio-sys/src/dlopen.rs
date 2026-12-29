// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Runtime `dlopen` loader for `libhf3fs_api_shared.so`.
//!
//! No 3FS headers or shared libraries are referenced at build time; symbols
//! are resolved lazily when a real `threefs://` backend is opened.

use std::ffi::{c_char, c_int, c_void};
use std::fmt;
use std::path::{Path, PathBuf};

use libloading::Library;

use crate::raw::{Hf3fsCqe, Hf3fsIor, Hf3fsIov, RawUsrBio, ThreeFsAbiGeneration};

#[derive(Debug, thiserror::Error)]
pub enum DlopenError {
    #[error(
        "3FS client library not found (searched: {searched}). Set LANCE_3FS_LIB_PATH to libhf3fs_api_shared.so"
    )]
    NotFound { searched: String },
    #[error("failed to load 3FS client library at {path}: {message}")]
    Load { path: String, message: String },
    #[error("3FS client library at {path} is missing symbol {symbol}")]
    MissingSymbol { path: String, symbol: String },
}

type FnIsHf3fs = unsafe extern "C" fn(c_int) -> bool;
type FnExtract = unsafe extern "C" fn(*mut c_char, c_int, *const c_char) -> c_int;
type FnRegFd = unsafe extern "C" fn(c_int, u64) -> c_int;
type FnDeregFd = unsafe extern "C" fn(c_int);
type FnIovCreate = unsafe extern "C" fn(*mut Hf3fsIov, *const c_char, usize, usize, c_int) -> c_int;
type FnIovDestroy = unsafe extern "C" fn(*mut Hf3fsIov);
type FnIorCreate4 = unsafe extern "C" fn(
    *mut Hf3fsIor,
    *const c_char,
    c_int,
    bool,
    c_int,
    c_int,
    c_int,
    u64,
) -> c_int;
type FnIorDestroy = unsafe extern "C" fn(*mut Hf3fsIor);
type FnPrepIo = unsafe extern "C" fn(
    *const Hf3fsIor,
    *const Hf3fsIov,
    bool,
    *mut c_void,
    c_int,
    usize,
    u64,
    *const c_void,
) -> c_int;
type FnSubmit = unsafe extern "C" fn(*const Hf3fsIor) -> c_int;
type FnWait = unsafe extern "C" fn(
    *const Hf3fsIor,
    *mut Hf3fsCqe,
    c_int,
    c_int,
    *const libc::timespec,
) -> c_int;
type FnIorSize = unsafe extern "C" fn(c_int) -> usize;

struct FnTable {
    is_hf3fs: Option<FnIsHf3fs>,
    extract_mount_point: FnExtract,
    reg_fd: FnRegFd,
    dereg_fd: FnDeregFd,
    iovcreate: FnIovCreate,
    iovdestroy: FnIovDestroy,
    iorcreate4: FnIorCreate4,
    iordestroy: FnIorDestroy,
    prep_io: FnPrepIo,
    submit_ios: FnSubmit,
    wait_for_ios: FnWait,
    ior_size: Option<FnIorSize>,
    abi_generation: ThreeFsAbiGeneration,
}

pub struct DlopenRawUsrBio {
    // Keeps the loaded library mapped for the lifetime of the function table.
    _lib: Library,
    path: PathBuf,
    funcs: FnTable,
}

// SAFETY: libloading::Library is safe to keep alive while raw symbol pointers
// are invoked; 3FS C API thread-safety boundaries are enforced above this
// layer by the caller (prep_io is serialized per ior).
unsafe impl Send for DlopenRawUsrBio {}
unsafe impl Sync for DlopenRawUsrBio {}

impl fmt::Debug for DlopenRawUsrBio {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DlopenRawUsrBio")
            .field("path", &self.path)
            .field("abi_generation", &self.funcs.abi_generation)
            .finish()
    }
}

unsafe fn resolve_symbol<T: Copy>(
    lib: &Library,
    path: &Path,
    name: &[u8],
) -> Result<T, DlopenError> {
    // SAFETY: caller guarantees the symbol has the exact C signature `T`.
    let sym = unsafe { lib.get::<T>(name) }.map_err(|_| DlopenError::MissingSymbol {
        path: path.display().to_string(),
        symbol: String::from_utf8_lossy(name)
            .trim_end_matches('\0')
            .to_string(),
    })?;
    Ok(*sym)
}

/// Non-mandatory probe: vnext exports the newer `hf3fs_iorcreate5` /
/// `hf3fs_ior_get_fd` symbols; main only has the legacy 21-symbol C surface.
unsafe fn detect_abi_generation(lib: &Library) -> ThreeFsAbiGeneration {
    // SAFETY: these symbols are only probed for presence, never called.
    let is_vnext = unsafe {
        lib.get::<unsafe extern "C" fn()>(b"hf3fs_iorcreate5\0")
            .is_ok()
            || lib
                .get::<unsafe extern "C" fn()>(b"hf3fs_ior_get_fd\0")
                .is_ok()
    };
    if is_vnext {
        ThreeFsAbiGeneration::Vnext
    } else {
        ThreeFsAbiGeneration::Main
    }
}

impl DlopenRawUsrBio {
    /// Load by search order: explicit path, `LANCE_3FS_LIB_PATH`,
    /// `libhf3fs_api_shared.so`, `/opt/3fs/lib/...`, `/usr/local/lib/...`.
    pub fn load(explicit: Option<&Path>) -> Result<Self, DlopenError> {
        let mut candidates: Vec<PathBuf> = Vec::new();
        if let Some(p) = explicit {
            candidates.push(p.to_path_buf());
        }
        if let Ok(env_path) = std::env::var("LANCE_3FS_LIB_PATH")
            && !env_path.is_empty()
        {
            candidates.push(PathBuf::from(env_path));
        }
        candidates.push(PathBuf::from("libhf3fs_api_shared.so"));
        candidates.push(PathBuf::from("/opt/3fs/lib/libhf3fs_api_shared.so"));
        candidates.push(PathBuf::from("/usr/local/lib/libhf3fs_api_shared.so"));

        let mut errors: Vec<String> = Vec::new();
        for candidate in &candidates {
            // SAFETY: loading a dynamic library executes its initializers; the
            // caller opts into loading the 3FS client when using real 3FS.
            let lib = match unsafe { Library::new(candidate) } {
                Ok(lib) => lib,
                Err(e) => {
                    errors.push(format!("{}: {e}", candidate.display()));
                    continue;
                }
            };
            let path = candidate.clone();
            let funcs = unsafe { Self::resolve_all(&lib, &path)? };
            return Ok(Self {
                _lib: lib,
                path,
                funcs,
            });
        }
        Err(DlopenError::NotFound {
            searched: errors.join("; "),
        })
    }

    unsafe fn resolve_all(lib: &Library, path: &Path) -> Result<FnTable, DlopenError> {
        let is_hf3fs = unsafe { lib.get::<FnIsHf3fs>(b"hf3fs_is_hf3fs\0") }
            .ok()
            .map(|s| *s);
        let ior_size = unsafe { lib.get::<FnIorSize>(b"hf3fs_ior_size\0") }
            .ok()
            .map(|s| *s);
        Ok(FnTable {
            is_hf3fs,
            extract_mount_point: unsafe {
                resolve_symbol::<FnExtract>(lib, path, b"hf3fs_extract_mount_point\0")?
            },
            reg_fd: unsafe { resolve_symbol::<FnRegFd>(lib, path, b"hf3fs_reg_fd\0")? },
            dereg_fd: unsafe { resolve_symbol::<FnDeregFd>(lib, path, b"hf3fs_dereg_fd\0")? },
            iovcreate: unsafe { resolve_symbol::<FnIovCreate>(lib, path, b"hf3fs_iovcreate\0")? },
            iovdestroy: unsafe {
                resolve_symbol::<FnIovDestroy>(lib, path, b"hf3fs_iovdestroy\0")?
            },
            iorcreate4: unsafe {
                resolve_symbol::<FnIorCreate4>(lib, path, b"hf3fs_iorcreate4\0")?
            },
            iordestroy: unsafe {
                resolve_symbol::<FnIorDestroy>(lib, path, b"hf3fs_iordestroy\0")?
            },
            prep_io: unsafe { resolve_symbol::<FnPrepIo>(lib, path, b"hf3fs_prep_io\0")? },
            submit_ios: unsafe { resolve_symbol::<FnSubmit>(lib, path, b"hf3fs_submit_ios\0")? },
            wait_for_ios: unsafe { resolve_symbol::<FnWait>(lib, path, b"hf3fs_wait_for_ios\0")? },
            ior_size,
            abi_generation: unsafe { detect_abi_generation(lib) },
        })
    }

    pub fn library_path(&self) -> &Path {
        &self.path
    }

    /// Detected 3FS USRBIO ABI generation of the loaded shared library.
    pub fn abi_generation(&self) -> ThreeFsAbiGeneration {
        self.funcs.abi_generation
    }
}

impl RawUsrBio for DlopenRawUsrBio {
    fn abi_generation(&self) -> ThreeFsAbiGeneration {
        self.funcs.abi_generation
    }

    fn ior_size(&self, entries: c_int) -> usize {
        match self.funcs.ior_size {
            // SAFETY: symbol signature matches `hf3fs_ior_size(int)`.
            Some(f) => unsafe { f(entries) },
            None => crate::raw::default_ior_size(entries),
        }
    }

    unsafe fn raw_is_hf3fs(&self, fd: c_int) -> bool {
        if let Some(f) = self.funcs.is_hf3fs {
            return unsafe { f(fd) };
        }
        crate::normalize::fd_is_hf3fs(fd)
    }

    unsafe fn raw_extract_mount_point(
        &self,
        buf: *mut c_char,
        size: c_int,
        path: *const c_char,
    ) -> c_int {
        unsafe { (self.funcs.extract_mount_point)(buf, size, path) }
    }

    unsafe fn raw_reg_fd(&self, fd: c_int, flags: u64) -> c_int {
        unsafe { (self.funcs.reg_fd)(fd, flags) }
    }

    unsafe fn raw_dereg_fd(&self, fd: c_int) {
        unsafe { (self.funcs.dereg_fd)(fd) };
    }

    unsafe fn raw_iovcreate(
        &self,
        iov: *mut Hf3fsIov,
        mp: *const c_char,
        size: usize,
        block_size: usize,
        numa: c_int,
    ) -> c_int {
        unsafe { (self.funcs.iovcreate)(iov, mp, size, block_size, numa) }
    }

    unsafe fn raw_iovdestroy(&self, iov: *mut Hf3fsIov) {
        unsafe { (self.funcs.iovdestroy)(iov) };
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
        unsafe {
            (self.funcs.iorcreate4)(ior, mp, entries, for_read, io_depth, timeout, numa, flags)
        }
    }

    unsafe fn raw_iordestroy(&self, ior: *mut Hf3fsIor) {
        unsafe { (self.funcs.iordestroy)(ior) };
    }

    unsafe fn raw_prep_io(
        &self,
        ior: *const Hf3fsIor,
        iov: *const Hf3fsIov,
        read: bool,
        ptr: *mut c_void,
        fd: c_int,
        off: usize,
        len: u64,
        userdata: *const c_void,
    ) -> c_int {
        unsafe { (self.funcs.prep_io)(ior, iov, read, ptr, fd, off, len, userdata) }
    }

    unsafe fn raw_submit_ios(&self, ior: *const Hf3fsIor) -> c_int {
        unsafe { (self.funcs.submit_ios)(ior) }
    }

    unsafe fn raw_wait_for_ios(
        &self,
        ior: *const Hf3fsIor,
        cqes: *mut Hf3fsCqe,
        max_cqe: c_int,
        min_results: c_int,
        abs_timeout: *const libc::timespec,
    ) -> c_int {
        unsafe { (self.funcs.wait_for_ios)(ior, cqes, max_cqe, min_results, abs_timeout) }
    }
}

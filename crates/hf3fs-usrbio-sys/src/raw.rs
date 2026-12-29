// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Exact `#[repr(C)]` definitions matching 3FS `hf3fs_usrbio.h`, plus the raw
//! C-level trait whose methods follow the original heterogeneous C return codes.

use std::ffi::{c_char, c_int, c_void};
use std::fmt;

/// 3FS FUSE superblock magic (`statfs.f_type` on compatible mounts; real FUSE
/// mounts report the kernel `FUSE_SUPER_MAGIC` through `fstatfs`, so mount
/// detection must prefer the ioctl below).
pub const HF3FS_SUPER_MAGIC: i64 = 0x8f3f_5fff;

/// 3FS FUSE ioctl `_IOR('h', 2, uint32_t)` (`HF3FS_IOC_GET_MAGIC_NUM` in
/// `fuse.h`): writes `HF3FS_SUPER_MAGIC` into the supplied `u32` on a 3FS mount.
pub const HF3FS_IOC_GET_MAGIC_NUM: libc::c_ulong = 0x8004_6802;

/// `hf3fs_reg_fd` flags from vnext `hf3fs_fuse_io.h`.
pub const HF3FS_REG_FD_NO_DUPFD: u64 = 1;
pub const HF3FS_REG_FD_DUPFD: u64 = 2;

/// `hf3fs_iorcreate4` / `hf3fs_iorcreate5` strict batch flag from vnext.
pub const HF3FS_IOR_STRICT_BATCH: u64 = 4;

/// `hf3fs_iorcreate4` read flags (`hf3fs_usrbio.h` / `hf3fs_fuse_io.h`).
pub const HF3FS_IOR_ALLOW_READ_UNCOMMITTED: u64 = 1;
pub const HF3FS_IOR_FORBID_READ_HOLES: u64 = 2;

/// 3FS FUSE ioctl `_IOR('h', 11, uint32_t)` (`HF3FS_IOC_FSYNC`, force fsync);
/// present in both `main` (`fuse.h`) and `vnext` (`fuse.h`).
pub const HF3FS_IOC_FSYNC: libc::c_ulong = 0x8004_680b;

/// Fallback implementation of `hf3fs_ior_size(entries)` for Linux 64-bit
/// (`IoRing::bytesRequired(entries)`): 4 x 4-byte ring markers + `sem_t` (32B)
/// + 4096B overhead + `(IoArgs 56 + IoCqe 24 + IoSqe 16) * (entries + 1)`.
pub fn default_ior_size(entries: i32) -> usize {
    let entries = entries.max(0) as usize;
    4096 + 16 + 32 + 96 * (entries + 1)
}

/// Which 3FS USRBIO C ABI generation a loaded library/mock speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreeFsAbiGeneration {
    /// Legacy `hf3fs_usrbio.h` generation (`main`): `reg_fd` always dups and
    /// returns `-dupfd`; no strict-batch / shared-iov symbols.
    Main,
    /// `hf3fs_fuse_io.h` generation (`vnext`): `reg_fd` defaults to no-dupfd
    /// returning `0`, exposes `hf3fs_iorcreate5` / `hf3fs_ior_get_fd` etc.
    Vnext,
}

impl ThreeFsAbiGeneration {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Vnext => "vnext",
        }
    }
}

impl fmt::Display for ThreeFsAbiGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Matches C `struct hf3fs_iov` (312 bytes on 64-bit Linux).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Hf3fsIov {
    pub base: *mut u8,              // offset 0   (8B)
    pub iovh: *mut c_void,          // offset 8   (8B)
    pub id: [u8; 16],               // offset 16  (16B, UUID)
    pub mount_point: [c_char; 256], // offset 32  (256B)
    pub size: usize,                // offset 288 (8B)
    pub block_size: usize,          // offset 296 (8B)
    pub numa: c_int,                // offset 304 (4B) + 4B tail padding = 312B
}

impl Hf3fsIov {
    #[inline]
    pub const fn zeroed() -> Self {
        // SAFETY: all-zero is a valid bit pattern for raw pointers, integers and
        // fixed-size arrays.
        unsafe { std::mem::zeroed() }
    }
}

impl fmt::Debug for Hf3fsIov {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hf3fsIov")
            .field("base", &self.base)
            .field("iovh", &self.iovh)
            .field("size", &self.size)
            .field("block_size", &self.block_size)
            .field("numa", &self.numa)
            .finish_non_exhaustive()
    }
}

/// Matches C `struct hf3fs_ior` (600 bytes on 64-bit Linux). Note the first
/// field embeds `Hf3fsIov` by value.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Hf3fsIor {
    pub iov: Hf3fsIov,              // offset 0   (312B)
    pub iorh: *mut c_void,          // offset 312 (8B)
    pub mount_point: [c_char; 256], // offset 320 (256B)
    pub for_read: bool,             // offset 576 (1B) + 3B implicit padding
    pub io_depth: c_int,            // offset 580 (4B)
    pub priority: c_int,            // offset 584 (4B)
    pub timeout: c_int,             // offset 588 (4B)
    pub flags: u64,                 // offset 592 (8B) = 600B
}

impl Hf3fsIor {
    #[inline]
    pub const fn zeroed() -> Self {
        Self {
            iov: Hf3fsIov::zeroed(),
            iorh: std::ptr::null_mut(),
            mount_point: [0; 256],
            for_read: false,
            io_depth: 0,
            priority: 0,
            timeout: 0,
            flags: 0,
        }
    }
}

impl fmt::Debug for Hf3fsIor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hf3fsIor")
            .field("iov", &self.iov)
            .field("iorh", &self.iorh)
            .field("for_read", &self.for_read)
            .field("io_depth", &self.io_depth)
            .field("priority", &self.priority)
            .field("timeout", &self.timeout)
            .field("flags", &self.flags)
            .finish_non_exhaustive()
    }
}

/// Matches C `struct hf3fs_cqe` (24 bytes on 64-bit Linux).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Hf3fsCqe {
    pub index: i32,              // offset 0   (4B)
    pub reserved: i32,           // offset 4   (4B)
    pub result: i64,             // offset 8   (8B, >= 0 bytes transferred, < 0 -errno)
    pub userdata: *const c_void, // offset 16  (8B) = 24B
}

impl Hf3fsCqe {
    #[inline]
    pub const fn zeroed() -> Self {
        Self {
            index: 0,
            reserved: 0,
            result: 0,
            userdata: std::ptr::null(),
        }
    }
}

// SAFETY: `userdata` is an opaque caller-supplied token that is never
// dereferenced by the USRBIO layer; passing the CQE value across threads is
// safe as long as the caller's token contract is respected.
unsafe impl Send for Hf3fsCqe {}
unsafe impl Sync for Hf3fsCqe {}

/// Raw C-level USRBIO interface: 1:1 mirror of `hf3fs_usrbio.h` signatures and
/// return-code conventions. Prefer [`crate::UsrBioSys`] in business code.
///
/// # Safety
///
/// Every raw method takes raw pointers (or fds) that must remain valid for the
/// duration of the call and conform to the `hf3fs_usrbio.h` contract.
#[allow(clippy::missing_safety_doc)]
pub trait RawUsrBio: Send + Sync + std::fmt::Debug + 'static {
    /// Detected/configured 3FS USRBIO ABI generation.
    fn abi_generation(&self) -> ThreeFsAbiGeneration {
        ThreeFsAbiGeneration::Main
    }

    /// C: `size_t hf3fs_ior_size(int entries)` — shared-memory bytes required
    /// for an ioring with `entries` requested slots. Optional symbol; backends
    /// without it fall back to [`default_ior_size`].
    fn ior_size(&self, entries: i32) -> usize {
        default_ior_size(entries)
    }

    /// C: `bool hf3fs_is_hf3fs(int fd)`.
    unsafe fn raw_is_hf3fs(&self, fd: c_int) -> bool;

    /// C: returns `mount_point.len() + 1` on success (if that exceeds `size`
    /// the buffer is not written and the required length is returned);
    /// returns `-1` when not on 3FS.
    ///
    /// WARNING: the real C implementation calls `boost::filesystem::canonical`
    /// without a catch block and can throw a C++ exception across the C ABI
    /// for non-existent or inaccessible paths.
    unsafe fn raw_extract_mount_point(
        &self,
        buf: *mut c_char,
        size: c_int,
        path: *const c_char,
    ) -> c_int;

    /// C: `<= 0` success (returns `-dup_fd` or `0`); `> 0` is a positive errno.
    unsafe fn raw_reg_fd(&self, fd: c_int, flags: u64) -> c_int;

    unsafe fn raw_dereg_fd(&self, fd: c_int);

    /// C: `0` success; `< 0` is `-errno`.
    unsafe fn raw_iovcreate(
        &self,
        iov: *mut Hf3fsIov,
        mp: *const c_char,
        size: usize,
        block_size: usize,
        numa: c_int,
    ) -> c_int;

    unsafe fn raw_iovdestroy(&self, iov: *mut Hf3fsIov);

    /// C: `0` success; `< 0` is `-errno`.
    #[allow(clippy::too_many_arguments)]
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
    ) -> c_int;

    unsafe fn raw_iordestroy(&self, ior: *mut Hf3fsIor);

    /// C: `size_t off, uint64_t len`; `>= 0` returns the ring slot index;
    /// `< 0` is `-errno`.
    #[allow(clippy::too_many_arguments)]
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
    ) -> c_int;

    /// C: `0` success; `< 0` is `-errno`.
    unsafe fn raw_submit_ios(&self, ior: *const Hf3fsIor) -> c_int;

    /// C: `>= 0` number of completed CQEs (`0` timeout); `< 0` is `-errno`.
    /// `abs_timeout` is compared against `CLOCK_REALTIME`.
    unsafe fn raw_wait_for_ios(
        &self,
        ior: *const Hf3fsIor,
        cqes: *mut Hf3fsCqe,
        max_cqe: c_int,
        min_results: c_int,
        abs_timeout: *const libc::timespec,
    ) -> c_int;
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
const _: () = {
    use std::mem::{offset_of, size_of};

    // Total: 3 size_of + 19 offset_of = 22 compile-time assertions.
    assert!(size_of::<Hf3fsIov>() == 312);
    assert!(offset_of!(Hf3fsIov, base) == 0);
    assert!(offset_of!(Hf3fsIov, iovh) == 8);
    assert!(offset_of!(Hf3fsIov, id) == 16);
    assert!(offset_of!(Hf3fsIov, mount_point) == 32);
    assert!(offset_of!(Hf3fsIov, size) == 288);
    assert!(offset_of!(Hf3fsIov, block_size) == 296);
    assert!(offset_of!(Hf3fsIov, numa) == 304);

    assert!(size_of::<Hf3fsIor>() == 600);
    assert!(offset_of!(Hf3fsIor, iov) == 0);
    assert!(offset_of!(Hf3fsIor, iorh) == 312);
    assert!(offset_of!(Hf3fsIor, mount_point) == 320);
    assert!(offset_of!(Hf3fsIor, for_read) == 576);
    assert!(offset_of!(Hf3fsIor, io_depth) == 580);
    assert!(offset_of!(Hf3fsIor, priority) == 584);
    assert!(offset_of!(Hf3fsIor, timeout) == 588);
    assert!(offset_of!(Hf3fsIor, flags) == 592);

    assert!(size_of::<Hf3fsCqe>() == 24);
    assert!(offset_of!(Hf3fsCqe, index) == 0);
    assert!(offset_of!(Hf3fsCqe, reserved) == 4);
    assert!(offset_of!(Hf3fsCqe, result) == 8);
    assert!(offset_of!(Hf3fsCqe, userdata) == 16);
};

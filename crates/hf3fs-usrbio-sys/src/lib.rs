// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![deny(unsafe_op_in_unsafe_fn)]

//! Thin, build-time-dependency-free C ABI bindings for 3FS USRBIO.
//!
//! Layers:
//! - [`raw`]: exact `#[repr(C)]` structs and the raw C-level [`RawUsrBio`] trait.
//! - [`normalize`]: normalized object-safe [`UsrBioSys`] trait, return-code
//!   conversions, pure-Rust mount point resolution and C-helper compatibility.
//! - [`dlopen`]: runtime loader for `libhf3fs_api_shared.so`.
//! - [`mock`]: deterministic simulator with fault injection and `MAP_SHARED`
//!   cross-process counters.

pub mod dlopen;
pub mod mock;
pub mod normalize;
pub mod raw;

pub use dlopen::{DlopenError, DlopenRawUsrBio};
pub use mock::{
    CountersHandle, MockFaultConfig, MockRawUsrBio, RecordedPrepIo, SharedMockCounters,
};
pub use normalize::{
    NormalizedUsrBio, SysError, SysResult, UsrBioSys, find_longest_mount_prefix, normalize_prep_io,
    normalize_reg_fd, normalize_zero_success, parse_hf3fs_mount_points, resolve_3fs_mount_point,
    unescape_mountinfo_field,
};
pub use raw::{
    HF3FS_IOC_FSYNC, HF3FS_IOC_GET_MAGIC_NUM, HF3FS_IOR_ALLOW_READ_UNCOMMITTED,
    HF3FS_IOR_FORBID_READ_HOLES, HF3FS_IOR_STRICT_BATCH, HF3FS_REG_FD_DUPFD, HF3FS_REG_FD_NO_DUPFD,
    HF3FS_SUPER_MAGIC, Hf3fsCqe, Hf3fsIor, Hf3fsIov, RawUsrBio, ThreeFsAbiGeneration,
    default_ior_size,
};

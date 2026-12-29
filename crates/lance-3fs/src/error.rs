// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Public error type for `lance-3fs`.

#[derive(Debug, thiserror::Error)]
pub enum ThreeFsError {
    #[error("3FS USRBIO system error: {0}")]
    Sys(#[from] hf3fs_usrbio_sys::SysError),

    #[error("zero-length allocation requested from IovPageArena")]
    ZeroLength,

    #[error("arena size {size} must be >= {min} and a multiple of 4096")]
    InvalidArenaSize { size: usize, min: usize },

    #[error("hf3fs_iov base {base:#x} or size {size} is not 4096-byte page aligned")]
    Alignment { base: usize, size: usize },

    #[error(
        "transient allocation length {requested} exceeds max transient chunk capacity {max_chunk}"
    )]
    TransientChunkTooLarge { requested: usize, max_chunk: usize },

    #[error(
        "lance-3fs USRBIO context cannot be shared across fork() \
         (created in pid {owner_pid}, accessed in pid {current_pid}). \
         In PyTorch DataLoader, set multiprocessing_context='spawn' and open lance.dataset() lazily inside worker processes."
    )]
    ForkViolation {
        owner_pid: libc::pid_t,
        current_pid: libc::pid_t,
    },

    #[error("failed to load 3FS client library: {message}")]
    LibraryLoad { message: String },

    #[error("invalid threefs configuration `{key}`: {reason}")]
    InvalidConfig { key: &'static str, reason: String },

    #[error("I/O error on `{path}`: {source}")]
    Io {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error(
        "unexpected short read / EOF on `{path}` at offset {offset}: \
         requested {expected} bytes, got {actual} bytes (cached file_size={file_size})"
    )]
    UnexpectedEof {
        path: std::path::PathBuf,
        offset: u64,
        expected: usize,
        actual: usize,
        file_size: u64,
    },

    #[error("read range {start}..{end} out of bounds for `{path}` (file_size={file_size})")]
    RangeOutOfBounds {
        path: std::path::PathBuf,
        start: u64,
        end: u64,
        file_size: u64,
    },

    #[error("invalid range {start}..{end} for `{path}` (start > end)")]
    InvalidRange {
        path: std::path::PathBuf,
        start: u64,
        end: u64,
    },

    #[error("batch of {requested} ranges exceeds shard limit {max}")]
    BatchTooLarge { requested: usize, max: usize },

    #[error(
        "/dev/shm capacity exhausted while initializing shard {shard_id} ({iov_bytes} bytes): {source}. \
         Increase container `--shm-size` (e.g. --shm-size=2g) or lower `threefs_shards` / `threefs_iov_bytes`."
    )]
    ShmExhausted {
        shard_id: usize,
        iov_bytes: usize,
        #[source]
        source: hf3fs_usrbio_sys::SysError,
    },

    #[error(
        "/dev/shm available bytes {avail_bytes} cannot fit a single iov of {required_bytes} bytes; \
         increase container --shm-size, lower threefs_iov_bytes, or enable fallback_pread_on_shm_exhausted"
    )]
    ShmBudgetInsufficient {
        required_bytes: u64,
        avail_bytes: u64,
    },

    #[error("lance-3fs reactor shard {shard_id} is shutting down")]
    ShuttingDown { shard_id: usize },

    #[error(
        "lance-3fs reaper thread for shard {shard_id} exited before completing token {token_id:?}"
    )]
    ReaperExited {
        shard_id: usize,
        token_id: Option<u64>,
    },

    #[error("failed to spawn reaper thread for shard {shard_id}: {source}")]
    ThreadSpawn {
        shard_id: usize,
        #[source]
        source: std::io::Error,
    },

    #[error("internal lance-3fs error: {message}")]
    Internal { message: String },
}

impl From<ThreeFsError> for lance_core::Error {
    fn from(err: ThreeFsError) -> Self {
        match err {
            ThreeFsError::Io {
                ref path,
                ref source,
            } if source.kind() == std::io::ErrorKind::NotFound => {
                lance_core::Error::not_found(path.display().to_string())
            }
            ThreeFsError::InvalidConfig { .. }
            | ThreeFsError::InvalidRange { .. }
            | ThreeFsError::RangeOutOfBounds { .. }
            | ThreeFsError::ZeroLength
            | ThreeFsError::InvalidArenaSize { .. } => {
                lance_core::Error::invalid_input_source(Box::new(err))
            }
            other => lance_core::Error::io_source(Box::new(other)),
        }
    }
}

impl From<ThreeFsError> for lance_core::storage::Error {
    fn from(err: ThreeFsError) -> Self {
        lance_core::Error::from(err).into()
    }
}

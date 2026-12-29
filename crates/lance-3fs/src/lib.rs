// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![deny(unsafe_op_in_unsafe_fn)]

//! Lance storage connector for DeepSeek 3FS USRBIO (Milestone M1 foundations).

pub mod config;
pub mod error;
pub mod fd_cache;
pub mod fork_guard;
pub mod iov_pool;
pub mod provider;
pub mod reactor;
pub mod reader;

pub use config::{ShmBudgetCheck, ThreeFsConfig, classify_shm_budget};
pub use error::ThreeFsError;
pub use fd_cache::{FileIdentity, RegisteredFdCache, RegisteredFile};
pub use fork_guard::PidGuard;
pub use iov_pool::{
    AlignedHeapBytes, DEFAULT_ARENA_BYTES, IOV_PAGE_SIZE, IovPageArena, IovSliceLease,
    MAX_TRANSIENT_CHUNK_CAP, MIN_ARENA_BYTES, ReadAllocPlan, TransientChunkPlan,
    TransientSliceLease,
};
pub use provider::{
    MountMode, MountResolver, PoolConfigKey, ThreeFsIoHookStats, ThreeFsRangeReaderFactory,
    ThreeFsStorageProvider, register_threefs_provider, register_threefs_provider_with_scheme,
    validate_threefs_url,
};
pub use reactor::{ShardDiagnostics, ShardStatsSnapshot, UsrBioReactorPool};
pub use reader::ThreeFsUsrBioReader;

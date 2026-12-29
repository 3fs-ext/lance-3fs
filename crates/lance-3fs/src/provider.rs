// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `StorageProvider` and `RangeReaderFactory` integration with `lance-io`.

use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use lance_core::deepsize::{Context as DeepSizeContext, DeepSizeOf};

use hf3fs_usrbio_sys::{
    DlopenRawUsrBio, NormalizedUsrBio, SysError, UsrBioSys, resolve_3fs_mount_point,
};
use lance_io::storage::backend::object_store::from_object_store;
use lance_io::storage::providers::{
    BackendConfig, RangeReaderFactory, ReaderOpenContext, StorageProvider,
};
use lance_io::storage::{Path as StoragePath, Result as StorageResult, StorageParams};
use lance_io::traits::Reader;
use object_store::local::LocalFileSystem;
use parking_lot::Mutex;
use url::Url;

use crate::config::ThreeFsConfig;
use crate::error::ThreeFsError;
use crate::reactor::{ShardDiagnostics, UsrBioReactorPool};
use crate::reader::ThreeFsUsrBioReader;

static NON_3FS_WARNED: AtomicBool = AtomicBool::new(false);

/// Validate a `threefs://` URI: absolute path with three slashes, no host,
/// query or fragment, and not the root path.
pub fn validate_threefs_url(url: &Url) -> lance_core::Result<()> {
    if url.host_str().is_some_and(|h| !h.is_empty())
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.path().starts_with('/')
        || url.path() == "/"
    {
        return Err(lance_core::Error::invalid_input(
            "threefs:// URI must be an absolute path with three slashes and no host/query/fragment, e.g. threefs:///mnt/3fs/dataset.lance",
        ));
    }
    Ok(())
}

fn to_physical_path(path: &StoragePath) -> PathBuf {
    PathBuf::from(format!("/{}", path.as_ref()))
}

static LOCAL_FALLBACK_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn local_fallback_runtime() -> &'static tokio::runtime::Runtime {
    LOCAL_FALLBACK_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("lance-3fs-local-fallback")
            .build()
            .expect("create lance-3fs local fallback runtime")
    })
}

pub(crate) fn spawn_blocking_compat<F, T>(f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::spawn_blocking(f)
    } else {
        // External Python extension: the upstream wheel's Tokio runtime is a
        // separate static copy. Run blocking work on our own runtime.
        local_fallback_runtime().spawn_blocking(f)
    }
}

fn storage_join_error(err: tokio::task::JoinError) -> lance_core::storage::Error {
    lance_core::Error::io_source(Box::new(err)).into()
}

/// Adapter around `ReaderOpenContext::open_local_fallback`'s reader.
///
/// An external Python extension statically links its own copy of `tokio` and
/// `lance-io`; a Tokio runtime entered by the upstream pylance wheel is not
/// visible to this copy's `Handle::current()`. When the factory is polled by
/// that foreign runtime, local fallback readers are opened and driven on our
/// own tiny runtime instead. In native Rust processes the current runtime is
/// used directly and this adapter is not installed.
struct FallbackRuntimeReader {
    inner: Arc<dyn Reader>,
}

impl std::fmt::Debug for FallbackRuntimeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FallbackRuntimeReader")
            .field("inner", &self.inner)
            .finish()
    }
}

impl DeepSizeOf for FallbackRuntimeReader {
    fn deep_size_of_children(&self, context: &mut DeepSizeContext) -> usize {
        self.inner.deep_size_of_children(context)
    }
}

impl FallbackRuntimeReader {
    fn spawn_read<T, F>(
        &self,
        make: impl FnOnce(Arc<dyn Reader>) -> F,
    ) -> BoxFuture<'static, StorageResult<T>>
    where
        T: Send + 'static,
        F: std::future::Future<Output = StorageResult<T>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let fut = make(inner);
        let join = local_fallback_runtime().spawn(fut);
        Box::pin(async move { join.await.map_err(storage_join_error)? })
    }
}

#[allow(deprecated)]
impl Reader for FallbackRuntimeReader {
    fn path(&self) -> &StoragePath {
        self.inner.path()
    }

    fn block_size(&self) -> usize {
        self.inner.block_size()
    }

    fn io_parallelism(&self) -> usize {
        self.inner.io_parallelism()
    }

    fn size(&self) -> BoxFuture<'_, StorageResult<usize>> {
        self.spawn_read(|inner| async move { inner.size().await })
    }

    fn size_u64(&self) -> BoxFuture<'_, StorageResult<u64>> {
        self.spawn_read(|inner| async move { inner.size_u64().await })
    }

    fn get_range(&self, range: std::ops::Range<usize>) -> BoxFuture<'static, StorageResult<Bytes>> {
        self.spawn_read(|inner| async move { inner.get_range(range).await })
    }

    fn get_range_u64(
        &self,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'static, StorageResult<Bytes>> {
        self.spawn_read(|inner| async move { inner.get_range_u64(range).await })
    }

    fn get_ranges_u64(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> BoxFuture<'static, StorageResult<Vec<Bytes>>> {
        self.spawn_read(|inner| async move { inner.get_ranges_u64(ranges).await })
    }

    fn get_all(&self) -> BoxFuture<'_, StorageResult<Bytes>> {
        self.spawn_read(|inner| async move { inner.get_all().await })
    }

    fn max_batched_ranges(&self) -> usize {
        self.inner.max_batched_ranges()
    }

    fn max_batched_read_bytes(&self) -> u64 {
        self.inner.max_batched_read_bytes()
    }

    fn try_get_range_sync(&self, range: std::ops::Range<u64>) -> Option<StorageResult<Bytes>> {
        self.inner.try_get_range_sync(range)
    }
}

async fn open_local_fallback_reader(
    ctx: &ReaderOpenContext<'_>,
    physical_path: &Path,
) -> StorageResult<Box<dyn Reader>> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return ctx.open_local_fallback(physical_path).await;
    }
    // `ReaderOpenContext` borrows caller-owned values for this call, so its
    // future cannot be moved to a `'static` runtime spawn. This block_on is
    // intentionally scoped to the one-shot open/stat inside
    // `open_local_fallback` (no data-plane read; used for <16 KiB files, ETag
    // fallback, and non-3FS local fallback). All subsequent range reads are
    // served asynchronously on `LOCAL_FALLBACK_RUNTIME` by
    // `FallbackRuntimeReader` below.
    let inner = local_fallback_runtime().block_on(ctx.open_local_fallback(physical_path))?;
    Ok(Box::new(FallbackRuntimeReader {
        inner: Arc::from(inner),
    }))
}

pub type MountResolver = Arc<dyn Fn(&Path) -> Result<PathBuf, SysError> + Send + Sync>;

#[derive(Clone)]
pub enum MountMode {
    Native,
    Custom {
        sys: Arc<dyn UsrBioSys>,
        resolver: MountResolver,
    },
}

impl std::fmt::Debug for MountMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Native => f.write_str("MountMode::Native"),
            Self::Custom { .. } => f.write_str("MountMode::Custom"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PoolConfigKey {
    pub shards: usize,
    pub iov_bytes: usize,
    pub ior_entries: u32,
    pub zero_copy: bool,
    pub fallback_pread_on_shm_exhausted: bool,
    pub max_cached_fds: usize,
    pub numa_node: i32,
    pub reaper_poll_ms: u64,
    pub io_hang_warn_ms: u64,
    pub shutdown_drain_timeout_ms: u64,
    pub max_batched_ranges: usize,
    pub max_batched_read_bytes: u64,
    pub strict_batch: bool,
}

impl From<&ThreeFsConfig> for PoolConfigKey {
    fn from(c: &ThreeFsConfig) -> Self {
        Self {
            shards: c.shards,
            iov_bytes: c.iov_bytes,
            ior_entries: c.ior_entries,
            zero_copy: c.zero_copy,
            fallback_pread_on_shm_exhausted: c.fallback_pread_on_shm_exhausted,
            max_cached_fds: c.max_cached_fds,
            numa_node: c.numa_node,
            reaper_poll_ms: c.reaper_poll_ms,
            io_hang_warn_ms: c.io_hang_warn_ms,
            shutdown_drain_timeout_ms: c.shutdown_drain_timeout_ms,
            max_batched_ranges: c.max_batched_ranges,
            max_batched_read_bytes: c.max_batched_read_bytes,
            strict_batch: c.strict_batch,
        }
    }
}

#[derive(Debug, Default)]
pub struct ThreeFsIoHookStats {
    pub usrbio_readers_opened: AtomicUsize,
    pub local_fallback_readers_opened: AtomicUsize,
    pub etag_bypass_count: AtomicUsize,
    pub small_file_fallback_count: AtomicUsize,
    pub non_3fs_fallback_count: AtomicUsize,
    pub get_range_calls: AtomicUsize,
    pub get_ranges_calls: AtomicUsize,
    pub get_ranges_total_subranges: AtomicUsize,
    recorded_batches: Mutex<Option<Vec<Vec<std::ops::Range<u64>>>>>,
}

impl ThreeFsIoHookStats {
    pub fn set_record_batches(&self, enabled: bool) {
        let mut guard = self.recorded_batches.lock();
        if enabled {
            if guard.is_none() {
                *guard = Some(Vec::new());
            }
        } else {
            *guard = None;
        }
    }

    pub fn drain_recorded_batches(&self) -> Vec<Vec<std::ops::Range<u64>>> {
        let mut guard = self.recorded_batches.lock();
        match guard.as_mut() {
            Some(v) => std::mem::take(v),
            None => Vec::new(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn record_get_range_call(&self, range: &std::ops::Range<u64>) {
        self.get_range_calls.fetch_add(1, Ordering::Relaxed);
        if let Some(v) = self.recorded_batches.lock().as_mut() {
            v.push(vec![range.clone()]);
        }
    }

    #[allow(dead_code)]
    pub(crate) fn record_get_ranges_call(&self, ranges: &[std::ops::Range<u64>]) {
        self.get_ranges_calls.fetch_add(1, Ordering::Relaxed);
        self.get_ranges_total_subranges
            .fetch_add(ranges.len(), Ordering::Relaxed);
        if let Some(v) = self.recorded_batches.lock().as_mut() {
            v.push(ranges.to_vec());
        }
    }
}

struct PoolRegistry {
    pools: Mutex<HashMap<(PathBuf, PoolConfigKey), Arc<UsrBioReactorPool>>>,
}

impl PoolRegistry {
    fn new() -> Self {
        Self {
            pools: Mutex::new(HashMap::new()),
        }
    }

    fn get_or_create(
        &self,
        config: &ThreeFsConfig,
        sys: Arc<dyn UsrBioSys>,
        mount_point: PathBuf,
    ) -> Result<Arc<UsrBioReactorPool>, ThreeFsError> {
        let key = (mount_point.clone(), PoolConfigKey::from(config));
        if let Some(pool) = self.pools.lock().get(&key) {
            return Ok(Arc::clone(pool));
        }
        let mount = CString::new(mount_point.as_os_str().as_bytes()).map_err(|_| {
            ThreeFsError::InvalidConfig {
                key: "mount_point",
                reason: "mount point contains interior NUL".into(),
            }
        })?;
        let pool = UsrBioReactorPool::new(config.clone(), sys, mount)?;
        let mut pools = self.pools.lock();
        Ok(Arc::clone(pools.entry(key).or_insert(pool)))
    }
}

struct ProviderShared {
    mode: MountMode,
    stats: Arc<ThreeFsIoHookStats>,
    pools: Arc<PoolRegistry>,
    native_sys: Mutex<HashMap<Option<PathBuf>, Arc<dyn UsrBioSys>>>,
}

impl ProviderShared {
    fn resolve_mount(&self, physical_path: &Path) -> Result<PathBuf, SysError> {
        match &self.mode {
            MountMode::Native => resolve_3fs_mount_point(physical_path),
            MountMode::Custom { resolver, .. } => resolver(physical_path),
        }
    }

    fn sys_for(
        &self,
        config: &ThreeFsConfig,
        _mount: &Path,
    ) -> Result<Arc<dyn UsrBioSys>, ThreeFsError> {
        match &self.mode {
            MountMode::Custom { sys, .. } => Ok(Arc::clone(sys)),
            MountMode::Native => {
                let key = config.lib_path.clone();
                if let Some(sys) = self.native_sys.lock().get(&key).cloned() {
                    return Ok(sys);
                }
                let raw = DlopenRawUsrBio::load(config.lib_path.as_deref()).map_err(|e| {
                    ThreeFsError::LibraryLoad {
                        message: e.to_string(),
                    }
                })?;
                let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
                self.native_sys.lock().insert(key, Arc::clone(&sys));
                Ok(sys)
            }
        }
    }
}

pub struct ThreeFsRangeReaderFactory {
    config: ThreeFsConfig,
    shared: Arc<ProviderShared>,
}

impl std::fmt::Debug for ThreeFsRangeReaderFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreeFsRangeReaderFactory")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl ThreeFsRangeReaderFactory {
    fn new(config: ThreeFsConfig, shared: Arc<ProviderShared>) -> Self {
        Self { config, shared }
    }
}

#[async_trait::async_trait]
impl RangeReaderFactory for ThreeFsRangeReaderFactory {
    async fn open_range_reader(
        &self,
        ctx: ReaderOpenContext<'_>,
    ) -> StorageResult<Option<Box<dyn Reader>>> {
        let physical_path = to_physical_path(ctx.path());
        let stats = &self.shared.stats;

        if ctx.expected_etag().is_some() {
            stats.etag_bypass_count.fetch_add(1, Ordering::Relaxed);
            stats
                .local_fallback_readers_opened
                .fetch_add(1, Ordering::Relaxed);
            return open_local_fallback_reader(&ctx, &physical_path)
                .await
                .map(Some);
        }

        if let Some(sz) = ctx.known_size() {
            if sz < self.config.min_usrbio_file_size {
                stats
                    .small_file_fallback_count
                    .fetch_add(1, Ordering::Relaxed);
                stats
                    .local_fallback_readers_opened
                    .fetch_add(1, Ordering::Relaxed);
                return open_local_fallback_reader(&ctx, &physical_path)
                    .await
                    .map(Some);
            }
        } else {
            match std::fs::metadata(&physical_path) {
                Ok(meta) => {
                    if meta.len() < self.config.min_usrbio_file_size {
                        stats
                            .small_file_fallback_count
                            .fetch_add(1, Ordering::Relaxed);
                        stats
                            .local_fallback_readers_opened
                            .fetch_add(1, Ordering::Relaxed);
                        return open_local_fallback_reader(&ctx, &physical_path)
                            .await
                            .map(Some);
                    }
                }
                Err(source) => {
                    return Err(ThreeFsError::Io {
                        path: physical_path,
                        source,
                    }
                    .into());
                }
            }
        }

        let mount_point = match self.shared.resolve_mount(&physical_path) {
            Ok(m) => m,
            Err(SysError::NotOn3fs) => {
                if self.config.fallback_non_3fs {
                    if !NON_3FS_WARNED.swap(true, Ordering::SeqCst) {
                        log::warn!(
                            "lance-3fs: path {} is not on a 3FS mount; falling back to local reader",
                            physical_path.display()
                        );
                    }
                    stats.non_3fs_fallback_count.fetch_add(1, Ordering::Relaxed);
                    stats
                        .local_fallback_readers_opened
                        .fetch_add(1, Ordering::Relaxed);
                    return open_local_fallback_reader(&ctx, &physical_path)
                        .await
                        .map(Some);
                }
                return Err(lance_core::storage::Error::from(ThreeFsError::Sys(
                    SysError::NotOn3fs,
                )));
            }
            Err(e) => {
                return Err(lance_core::storage::Error::from(ThreeFsError::Sys(e)));
            }
        };

        let sys = self.shared.sys_for(&self.config, &mount_point)?;
        let pool = self
            .shared
            .pools
            .get_or_create(&self.config, sys, mount_point)?;
        let reg_file = pool.prewarm_file(&physical_path, ctx.known_size()).await?;
        let actual_size = reg_file.size();
        if actual_size < self.config.min_usrbio_file_size {
            stats
                .small_file_fallback_count
                .fetch_add(1, Ordering::Relaxed);
            stats
                .local_fallback_readers_opened
                .fetch_add(1, Ordering::Relaxed);
            let _ = pool.invalidate_file(&physical_path);
            drop(reg_file);
            return open_local_fallback_reader(&ctx, &physical_path)
                .await
                .map(Some);
        }
        stats.usrbio_readers_opened.fetch_add(1, Ordering::Relaxed);
        let reader = ThreeFsUsrBioReader::new(
            pool,
            physical_path,
            ctx.path().clone(),
            actual_size,
            Arc::clone(ctx.io_tracker()),
            Arc::clone(stats),
            ctx.io_parallelism(),
            // Used only for Footer tail-block reads; scheduler range
            // coalescing is controlled separately by BackendConfig's `0`.
            self.config.coalesce_block_size.max(4096),
            self.config.max_batched_ranges,
            self.config.max_batched_read_bytes,
        );
        Ok(Some(Box::new(reader)))
    }
}

pub struct ThreeFsStorageProvider {
    shared: Arc<ProviderShared>,
}

impl std::fmt::Debug for ThreeFsStorageProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreeFsStorageProvider")
            .field("mode", &self.shared.mode)
            .finish_non_exhaustive()
    }
}

impl ThreeFsStorageProvider {
    pub fn new() -> Self {
        Self::with_mode(MountMode::Native)
    }

    pub fn with_mock(sys: Arc<dyn UsrBioSys>) -> Self {
        let resolver: MountResolver = Arc::new(|_| Ok(PathBuf::from("/mock/3fs")));
        Self::with_mode(MountMode::Custom { sys, resolver })
    }

    pub fn with_custom_mount_resolver(sys: Arc<dyn UsrBioSys>, resolver: MountResolver) -> Self {
        Self::with_mode(MountMode::Custom { sys, resolver })
    }

    fn with_mode(mode: MountMode) -> Self {
        Self {
            shared: Arc::new(ProviderShared {
                mode,
                stats: Arc::new(ThreeFsIoHookStats::default()),
                pools: Arc::new(PoolRegistry::new()),
                native_sys: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn stats(&self) -> &Arc<ThreeFsIoHookStats> {
        &self.shared.stats
    }

    pub fn set_record_batches(&self, enabled: bool) {
        self.shared.stats.set_record_batches(enabled);
    }

    pub fn drain_recorded_batches(&self) -> Vec<Vec<std::ops::Range<u64>>> {
        self.shared.stats.drain_recorded_batches()
    }

    pub fn active_zc_address_ranges(&self) -> Vec<std::ops::Range<usize>> {
        let mut out = Vec::new();
        for pool in self.shared.pools.pools.lock().values() {
            out.extend(pool.arena_zc_address_ranges());
        }
        out
    }

    /// Eagerly create all shards in every registered pool (used by benchmark
    /// warmup to exclude shm/MR cold-start from measured timings).
    pub fn prewarm_pools(&self) -> Result<usize, ThreeFsError> {
        let pools: Vec<_> = self.shared.pools.pools.lock().values().cloned().collect();
        let mut total = 0usize;
        for pool in pools {
            total += pool.prewarm_shards()?;
        }
        Ok(total)
    }

    pub fn pool_diagnostics(&self) -> Vec<Vec<ShardDiagnostics>> {
        let mut out = Vec::new();
        for pool in self.shared.pools.pools.lock().values() {
            let diags: Vec<ShardDiagnostics> = pool.diagnostics().into_iter().flatten().collect();
            out.push(diags);
        }
        out
    }
}

impl Default for ThreeFsStorageProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl StorageProvider for ThreeFsStorageProvider {
    async fn new_backend(
        &self,
        base_path: Url,
        params: &StorageParams,
    ) -> lance_core::Result<BackendConfig> {
        validate_threefs_url(&base_path)?;
        let options = params.storage_options().cloned().unwrap_or_default();
        let config = ThreeFsConfig::from_storage_options(&options)?;
        let factory = Arc::new(ThreeFsRangeReaderFactory::new(
            config.clone(),
            Arc::clone(&self.shared),
        ));
        let backend = from_object_store(Arc::new(LocalFileSystem::new()));
        let mut cfg = BackendConfig::new(backend, "threefs")
            .with_is_remote(false)
            .with_block_size(config.coalesce_block_size)
            .with_max_iop_size(config.max_iop_size)
            .with_whole_page_reads(true)
            .with_max_batched_ranges_hint(config.max_batched_ranges)
            .with_max_batched_read_bytes_hint(config.max_batched_read_bytes)
            .with_prefers_lite_scheduler(config.prefers_lite_scheduler)
            .with_range_reader_factory(factory);
        cfg.is_local = false;
        cfg.is_remote = false;
        cfg.io_parallelism = config.io_parallelism;
        Ok(cfg)
    }

    fn extract_path(&self, url: &Url) -> lance_core::Result<StoragePath> {
        validate_threefs_url(url)?;
        StoragePath::from_url_path(url.path())
            .map_err(|e| lance_core::Error::invalid_input_source(Box::new(e)))
    }

    fn calculate_storage_prefix(
        &self,
        url: &Url,
        _storage_options: Option<&HashMap<String, String>>,
    ) -> lance_core::Result<String> {
        validate_threefs_url(url)?;
        Ok(format!("{}$", url.scheme()))
    }
}

/// Register the `threefs` provider into a Lance `StorageRegistry`.
pub fn register_threefs_provider(
    registry: &lance_io::storage::StorageRegistry,
    provider: Arc<ThreeFsStorageProvider>,
) {
    let dyn_provider: Arc<dyn StorageProvider> = provider;
    registry.insert("threefs", dyn_provider);
}

pub fn register_threefs_provider_with_scheme(
    registry: &lance_io::storage::StorageRegistry,
    scheme: &str,
    provider: Arc<ThreeFsStorageProvider>,
) {
    let dyn_provider: Arc<dyn StorageProvider> = provider;
    registry.insert(scheme, dyn_provider);
}

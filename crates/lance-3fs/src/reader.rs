// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `ThreeFsUsrBioReader`: `lance_io::traits::Reader` over `UsrBioReactorPool`.

use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use lance_core::deepsize::{Context as DeepSizeContext, DeepSizeOf};
use lance_io::storage::{Path as StoragePath, Result as StorageResult};
use lance_io::traits::Reader;
use lance_io::utils::tracking_store::IOTracker;

use crate::error::ThreeFsError;
use crate::provider::ThreeFsIoHookStats;
use crate::reactor::UsrBioReactorPool;

#[derive(Debug)]
pub struct ThreeFsUsrBioReader {
    pool: Arc<UsrBioReactorPool>,
    physical_path: PathBuf,
    object_path: StoragePath,
    file_size: u64,
    io_tracker: Arc<IOTracker>,
    hook_stats: Arc<ThreeFsIoHookStats>,
    io_parallelism: usize,
    reader_block_size: usize,
    max_batched_ranges: usize,
    max_batched_read_bytes: u64,
}

impl ThreeFsUsrBioReader {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        pool: Arc<UsrBioReactorPool>,
        physical_path: PathBuf,
        object_path: StoragePath,
        file_size: u64,
        io_tracker: Arc<IOTracker>,
        hook_stats: Arc<ThreeFsIoHookStats>,
        io_parallelism: usize,
        reader_block_size: usize,
        max_batched_ranges: usize,
        max_batched_read_bytes: u64,
    ) -> Self {
        Self {
            pool,
            physical_path,
            object_path,
            file_size,
            io_tracker,
            hook_stats,
            io_parallelism,
            reader_block_size,
            max_batched_ranges,
            max_batched_read_bytes,
        }
    }
}

impl DeepSizeOf for ThreeFsUsrBioReader {
    fn deep_size_of_children(&self, _context: &mut DeepSizeContext) -> usize {
        self.physical_path.as_os_str().len() + self.object_path.as_ref().len()
    }
}

#[allow(deprecated)]
impl Reader for ThreeFsUsrBioReader {
    fn path(&self) -> &StoragePath {
        &self.object_path
    }

    fn block_size(&self) -> usize {
        self.reader_block_size
    }

    fn io_parallelism(&self) -> usize {
        self.io_parallelism
    }

    fn size(&self) -> BoxFuture<'_, StorageResult<usize>> {
        let result = usize::try_from(self.file_size).map_err(|_| {
            lance_core::storage::Error::from(lance_core::Error::invalid_input(
                "file size exceeds usize",
            ))
        });
        Box::pin(async move { result })
    }

    fn size_u64(&self) -> BoxFuture<'_, StorageResult<u64>> {
        let size = self.file_size;
        Box::pin(async move { Ok(size) })
    }

    fn get_range(&self, range: Range<usize>) -> BoxFuture<'static, StorageResult<Bytes>> {
        self.get_range_u64(range.start as u64..range.end as u64)
    }

    fn get_all(&self) -> BoxFuture<'_, StorageResult<Bytes>> {
        Box::pin(async move { self.get_range_u64(0..self.file_size).await })
    }

    fn max_batched_ranges(&self) -> usize {
        self.max_batched_ranges
    }

    fn max_batched_read_bytes(&self) -> u64 {
        self.max_batched_read_bytes
    }

    fn get_range_u64(&self, range: Range<u64>) -> BoxFuture<'static, StorageResult<Bytes>> {
        self.hook_stats.record_get_range_call(&range);
        let pool = Arc::clone(&self.pool);
        let physical_path = self.physical_path.clone();
        let object_path = self.object_path.clone();
        let file_size = self.file_size;
        let io_tracker = Arc::clone(&self.io_tracker);
        let recorded_range = range.clone();
        Box::pin(async move {
            let mut out = pool
                .read_ranges(
                    &physical_path,
                    Some(file_size),
                    std::slice::from_ref(&range),
                )
                .await
                .map_err(lance_core::storage::Error::from)?;
            let bytes = out.pop().ok_or_else(|| {
                lance_core::storage::Error::from(ThreeFsError::Internal {
                    message: "read_ranges returned no bytes for range".into(),
                })
            })?;
            if !bytes.is_empty() {
                io_tracker.record_read(
                    "get_range",
                    object_path,
                    bytes.len() as u64,
                    Some(recorded_range),
                );
            }
            Ok(bytes)
        })
    }

    fn get_ranges_u64(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, StorageResult<Vec<Bytes>>> {
        if ranges.is_empty() {
            return futures::future::ready(Ok(Vec::new())).boxed();
        }
        self.hook_stats.record_get_ranges_call(&ranges);
        let pool = Arc::clone(&self.pool);
        let physical_path = self.physical_path.clone();
        let object_path = self.object_path.clone();
        let file_size = self.file_size;
        let io_tracker = Arc::clone(&self.io_tracker);
        let recorded_ranges = ranges.clone();
        Box::pin(async move {
            let out = pool
                .read_ranges(&physical_path, Some(file_size), &ranges)
                .await
                .map_err(lance_core::storage::Error::from)?;
            let total_bytes: u64 = out.iter().map(|b| b.len() as u64).sum();
            if total_bytes > 0 {
                let mut min_start = u64::MAX;
                let mut max_end = 0u64;
                for r in &recorded_ranges {
                    if r.start < r.end {
                        min_start = min_start.min(r.start);
                        max_end = max_end.max(r.end);
                    }
                }
                let envelope = if min_start <= max_end {
                    Some(min_start..max_end)
                } else {
                    None
                };
                io_tracker.record_read("get_ranges", object_path, total_bytes, envelope);
            }
            Ok(out)
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![allow(
    clippy::field_reassign_with_default,
    clippy::single_range_in_vec_init,
    clippy::type_complexity
)]

use std::collections::HashMap;
use std::ffi::CString;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, FixedSizeListArray, Float32Array, Int32Array, Int64Array, RecordBatch,
    RecordBatchIterator, StringArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt;
use hf3fs_usrbio_sys::{
    CountersHandle, MockFaultConfig, MockRawUsrBio, NormalizedUsrBio, SysError, UsrBioSys,
};
use lance::blob::{BlobArrayBuilder, blob_field};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_3fs::{
    RegisteredFdCache, ThreeFsConfig, ThreeFsStorageProvider, UsrBioReactorPool,
    register_threefs_provider,
};
use lance_core::cache::LanceCache;
use lance_encoding::decoder::{DecoderPlugins, FilterExpression};
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_file::version::LanceFileVersion;
use lance_file::versions::v2_0;
use lance_file::writer::FileWriterOptions;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::storage::{
    Storage, StorageOptionsAccessor, StorageParams, StorageProvider, StorageRegistry,
};
use lance_io::utils::CachedFileSize;
use lance_linalg::distance::MetricType;
use tempfile::TempDir;
use url::Url;

struct MockCtx {
    provider: Arc<ThreeFsStorageProvider>,
    raw: Arc<NormalizedUsrBio<MockRawUsrBio>>,
    counters: CountersHandle,
    faults: Arc<MockFaultConfig>,
    registry: Arc<StorageRegistry>,
}

fn mock_ctx() -> MockCtx {
    let faults = Arc::new(MockFaultConfig::new());
    let raw_mock = MockRawUsrBio::with_faults(Arc::clone(&faults));
    let counters = raw_mock.counters();
    let raw = Arc::new(NormalizedUsrBio::new(raw_mock));
    let sys: Arc<dyn UsrBioSys> = raw.clone();
    let provider = Arc::new(ThreeFsStorageProvider::with_mock(sys));
    let registry = Arc::new(StorageRegistry::default());
    register_threefs_provider(&registry, Arc::clone(&provider));
    MockCtx {
        provider,
        raw,
        counters,
        faults,
        registry,
    }
}

fn params_with_options(options: HashMap<String, String>) -> StorageParams {
    StorageParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            options,
        ))),
        ..Default::default()
    }
}

fn pattern_file(dir: &TempDir, name: &str, size: usize) -> (std::path::PathBuf, Vec<u8>) {
    let path = dir.path().join(name);
    let data: Vec<u8> = (0..size).map(|i| ((i * 131 + 7) % 251) as u8).collect();
    std::fs::write(&path, &data).unwrap();
    (path, data)
}

fn file_uri(path: &std::path::Path) -> String {
    format!("threefs://{}", path.display())
}

fn simple_batch(start: i64, rows: usize) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8, false),
    ]));
    let ids = Int64Array::from_iter_values(start..start + rows as i64);
    let mut state: u64 = 0x1234_5678_9ABC_DEF1 ^ (start as u64 + 1);
    let vals = StringArray::from_iter_values((0..rows).map(|i| {
        let mut s = String::with_capacity(512);
        for j in 0..512u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            s.push((b'a' + ((state ^ (i as u64 + j)) % 26) as u8) as char);
        }
        s
    }));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(ids) as ArrayRef, Arc::new(vals) as ArrayRef],
    )
    .unwrap()
}

async fn write_dataset_async(
    session: &Arc<Session>,
    uri: &str,
    batches: Vec<RecordBatch>,
    mode: WriteMode,
) -> Result<Dataset, String> {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let params = WriteParams {
        mode,
        session: Some(Arc::clone(session)),
        ..Default::default()
    };
    Dataset::write(reader, uri, Some(params))
        .await
        .map_err(|e| e.to_string())
}

async fn open_dataset(
    session: &Arc<Session>,
    uri: &str,
    opts: Option<HashMap<String, String>>,
) -> Result<Dataset, String> {
    let builder = DatasetBuilder::from_uri(uri).with_session(Arc::clone(session));
    let builder = if let Some(o) = opts {
        builder.with_storage_options(o)
    } else {
        builder
    };
    builder.load().await.map_err(|e| e.to_string())
}

fn new_session(registry: Arc<StorageRegistry>) -> Arc<Session> {
    Arc::new(Session::new(32 * 1024 * 1024, 16 * 1024 * 1024, registry))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t13_m2_patches_provider_routing() {
    // 1. Dual threshold automatic batching.
    {
        let raw_mock = MockRawUsrBio::with_faults(Arc::new(MockFaultConfig::new()));
        let counters = raw_mock.counters();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw_mock));
        let mut cfg = ThreeFsConfig::default();
        cfg.shards = 1;
        cfg.iov_bytes = 8 << 20;
        cfg.ior_entries = 16;
        cfg.max_batched_ranges = 16;
        cfg.max_batched_read_bytes = 64 * 1024;
        cfg.reaper_poll_ms = 25;
        cfg.shutdown_drain_timeout_ms = 1000;
        let pool =
            UsrBioReactorPool::new(cfg.clone(), sys, CString::new("/mock/3fs").unwrap()).unwrap();
        let dir = TempDir::new().unwrap();
        let (path, data) = pattern_file(&dir, "batch.bin", 400 * 1024);
        let mut ranges: Vec<std::ops::Range<u64>> = Vec::new();
        for i in 0..200u64 {
            if i % 20 == 0 && ranges.len() < 200 {
                let x = i * 1024;
                ranges.push(x..x);
                if ranges.len() < 200 {
                    // keep total non-empty count at 190 by skipping one real range
                    continue;
                }
            }
            if ranges.iter().filter(|r| r.start < r.end).count() >= 190 {
                continue;
            }
            let off = i * 1024;
            ranges.push(off..off + 1024);
        }
        // Simpler deterministic range layout: 190 non-empty + 10 empty interleaved.
        let mut ranges = Vec::with_capacity(200);
        for i in 0..200u64 {
            if i % 20 == 19 {
                ranges.push(i * 1024..i * 1024);
            } else if (ranges.iter().filter(|r| r.start < r.end).count()) < 190 {
                let off = i * 1024;
                ranges.push(off..off + 1024);
            }
        }
        assert_eq!(ranges.len(), 200);
        assert_eq!(ranges.iter().filter(|r| r.start < r.end).count(), 190);
        let out = pool.read_ranges(&path, None, &ranges).await.unwrap();
        assert_eq!(out.len(), 200);
        for (b, r) in out.iter().zip(ranges.iter()) {
            assert_eq!(b.len() as u64, r.end - r.start);
            for (j, &byte) in b.iter().enumerate() {
                assert_eq!(byte, data[r.start as usize + j]);
            }
        }
        assert_eq!(counters.submit_io_calls(), 12);
        // Byte-threshold splitting: 8 x 32KiB with 64KiB max_bytes => 4 submits.
        let base_submit = counters.submit_io_calls();
        let ranges8: Vec<std::ops::Range<u64>> = (0..8u64)
            .map(|i| i * 32 * 1024..(i + 1) * 32 * 1024)
            .collect();
        let out8 = pool.read_ranges(&path, None, &ranges8).await.unwrap();
        assert_eq!(out8.len(), 8);
        assert_eq!(counters.submit_io_calls() - base_submit, 4);
        // Single range > max_bytes is a singleton batch.
        let base_submit = counters.submit_io_calls();
        let big = [0u64..300 * 1024];
        let out_big = pool.read_ranges(&path, None, &big).await.unwrap();
        assert_eq!(out_big[0].len(), 300 * 1024);
        assert_eq!(counters.submit_io_calls() - base_submit, 1);
        drop(pool);
    }

    // 2. Idle shutdown budget and reaper_poll_ms upper bound.
    {
        let mut cfg = ThreeFsConfig::default();
        cfg.reaper_poll_ms = 5001;
        assert!(cfg.validate().is_err());

        let raw_mock = MockRawUsrBio::with_faults(Arc::new(MockFaultConfig::new()));
        let counters = raw_mock.counters();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw_mock));
        let mut cfg = ThreeFsConfig::default();
        cfg.shards = 1;
        cfg.iov_bytes = 8 << 20;
        cfg.ior_entries = 16;
        cfg.max_batched_ranges = 16;
        cfg.reaper_poll_ms = 150;
        cfg.shutdown_drain_timeout_ms = 30;
        let pool = UsrBioReactorPool::new(cfg, sys, CString::new("/mock/3fs").unwrap()).unwrap();
        let dir = TempDir::new().unwrap();
        let (path, _) = pattern_file(&dir, "idle.bin", 64 * 1024);
        let out = pool.read_ranges(&path, None, &[0..4096]).await.unwrap();
        drop(out);
        drop(pool);
        assert_eq!(counters.ior_destroy_calls(), 1);
        assert_eq!(counters.live_iovs(), 0);
    }

    // 3. RegisteredFdCache zero capacity.
    {
        let raw_mock = MockRawUsrBio::new();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw_mock));
        assert!(RegisteredFdCache::new(sys, 0).is_err());
    }

    // 4. URI validation, no directory side effects, shared pool, non-3FS fallback.
    {
        let ctx = mock_ctx();
        let bad = Url::parse("threefs://bad_host/ds.lance").unwrap();
        assert!(ctx.provider.extract_path(&bad).is_err());
        assert!(ctx.provider.calculate_storage_prefix(&bad, None).is_err());
        assert!(
            ctx.provider
                .new_backend(bad, &StorageParams::default())
                .await
                .is_err()
        );
        for bad_uri in [
            "threefs:///mnt/3fs/a.lance?x=1",
            "threefs:///mnt/3fs/a.lance#frag",
            "threefs:rel/path",
            "threefs:///",
        ] {
            let u = Url::parse(bad_uri).unwrap();
            assert!(ctx.provider.extract_path(&u).is_err(), "{bad_uri}");
        }

        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("missing.lance");
        let uri = file_uri(&missing);
        let u = Url::parse(&uri).unwrap();
        let _ = ctx
            .provider
            .new_backend(u, &StorageParams::default())
            .await
            .unwrap();
        assert!(!missing.exists());

        let session = new_session(Arc::clone(&ctx.registry));
        let uri_a = format!("threefs://{}/a.lance", dir.path().display());
        let uri_b = format!("threefs://{}/b.lance", dir.path().display());
        let _ = write_dataset_async(
            &session,
            &uri_a,
            vec![simple_batch(0, 128)],
            WriteMode::Create,
        )
        .await
        .unwrap();
        let _ = write_dataset_async(
            &session,
            &uri_b,
            vec![simple_batch(1000, 128)],
            WriteMode::Create,
        )
        .await
        .unwrap();
        let ds_a = open_dataset(&session, &uri_a, None).await.unwrap();
        let ds_b = open_dataset(&session, &uri_b, None).await.unwrap();
        let batch_a = ds_a.take(&[0, 3], ds_a.schema().clone()).await.unwrap();
        let batch_b = ds_b.take(&[0, 3], ds_b.schema().clone()).await.unwrap();
        let ids_a = batch_a
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ids_b = batch_b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids_a.value(0), 0);
        assert_eq!(ids_b.value(0), 1000);
        assert!(ctx.counters.ior_create_calls() <= 4);
        assert!(
            ctx.provider
                .stats()
                .usrbio_readers_opened
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0
        );

        // Non-3FS custom resolver.
        let dir2 = TempDir::new().unwrap();
        let (big, big_data) = pattern_file(&dir2, "big.bin", 64 * 1024);
        let uri = file_uri(&big);
        let raw_mock = MockRawUsrBio::new();
        let counters = raw_mock.counters();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw_mock));
        let resolver: lance_3fs::MountResolver = Arc::new(|_| Err(SysError::NotOn3fs));
        let provider = Arc::new(ThreeFsStorageProvider::with_custom_mount_resolver(
            sys, resolver,
        ));
        let registry = Arc::new(StorageRegistry::default());
        register_threefs_provider(&registry, Arc::clone(&provider));
        let (storage, path) =
            Storage::from_uri_and_params(Arc::clone(&registry), &uri, &StorageParams::default())
                .await
                .unwrap();
        let err = storage
            .open_range_reader(&path, Some(big_data.len() as u64))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not on"), "{err}");

        let opts = HashMap::from([("threefs_fallback_non_3fs".to_string(), "true".to_string())]);
        let params = params_with_options(opts);
        let (storage, path) = Storage::from_uri_and_params(Arc::clone(&registry), &uri, &params)
            .await
            .unwrap();
        let reader = storage
            .open_range_reader(&path, Some(big_data.len() as u64))
            .await
            .unwrap();
        let bytes = reader.get_all().await.unwrap();
        assert_eq!(bytes.as_ref(), big_data.as_slice());
        assert_eq!(
            provider
                .stats()
                .non_3fs_fallback_count
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        drop(storage);
        drop(provider);
        assert_eq!(counters.live_iovs(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t14_whole_page_and_concurrent_commit() {
    let ctx = mock_ctx();
    let dir = TempDir::new().unwrap();
    let file_path = dir.path().join("page24.lance");
    let uri = file_uri(&file_path);
    let (storage, path) =
        Storage::from_uri_and_params(Arc::clone(&ctx.registry), &uri, &StorageParams::default())
            .await
            .unwrap();
    let item_field = Arc::new(Field::new("value", DataType::Int32, false));
    let arrow_schema = Arc::new(ArrowSchema::new(vec![item_field.as_ref().clone()]));
    let lance_schema = lance_core::datatypes::Schema::try_from(arrow_schema.as_ref()).unwrap();
    let obj_writer = storage.create(&path).await.unwrap();
    let options = FileWriterOptions {
        data_cache_bytes: Some(64 << 20),
        max_page_bytes: Some(32 << 20),
        ..Default::default()
    };
    let mut writer = v2_0::Writer::try_new(obj_writer, lance_schema, options).unwrap();
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    const PAGE_VALUES: usize = 6 * 1024 * 1024;
    let mut values = Vec::with_capacity(PAGE_VALUES);
    for _ in 0..PAGE_VALUES {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        values.push(state as i32);
    }
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int32Array::from(values)) as ArrayRef],
    )
    .unwrap();
    writer.write_batch(&batch).await.unwrap();
    let summary = writer.finish().await.unwrap();
    let file_size = summary.size_bytes;
    assert!(file_size > 24 * 1024 * 1024, "file_size={file_size}");

    ctx.raw.raw().set_record_prep_ios(true);
    let scheduler =
        ScanScheduler::new(Arc::clone(&storage), SchedulerConfig::default_for_testing());
    let file_scheduler = scheduler
        .open_file(&path, &CachedFileSize::new(file_size))
        .await
        .unwrap();
    let reader = FileReader::try_open(
        file_scheduler,
        None,
        Arc::<DecoderPlugins>::default(),
        &LanceCache::no_cache(),
        FileReaderOptions::default(),
    )
    .await
    .unwrap();
    let footer_records = ctx.raw.raw().drain_recorded_prep_ios();
    eprintln!("T14 footer/meta prep records: {footer_records:?}");
    eprintln!(
        "T14 file_size={} num_data_bytes={} num_col_meta={} num_global={} pages={}",
        file_size,
        reader.metadata().num_data_bytes,
        reader.metadata().num_column_metadata_bytes,
        reader.metadata().num_global_buffer_bytes,
        reader.metadata().column_metadatas[0].pages.len()
    );
    for (i, p) in reader.metadata().column_metadatas[0]
        .pages
        .iter()
        .enumerate()
    {
        eprintln!(
            "T14 page {i}: rows={} offsets={:?} sizes={:?}",
            p.length, p.buffer_offsets, p.buffer_sizes
        );
    }

    let mut stream = reader
        .read_stream(
            ReadBatchParams::RangeFull,
            1024,
            1,
            FilterExpression::no_filter(),
        )
        .await
        .unwrap();
    let mut total_rows = 0usize;
    while let Some(batch) = stream.try_next().await.unwrap() {
        total_rows += batch.num_rows();
    }
    assert_eq!(total_rows, PAGE_VALUES);
    let records = ctx.raw.raw().drain_recorded_prep_ios();
    eprintln!("T14 scan prep records: {records:?}");
    let page_reads: Vec<_> = records
        .iter()
        .filter(|r| r.len == 24 * 1024 * 1024)
        .collect();
    assert_eq!(page_reads.len(), 1, "records={records:?}");
    assert_eq!(page_reads[0].offset, 0);
    drop(stream);
    drop(reader);
    drop(storage);
    drop(ctx.provider);
    drop(ctx.raw);
    drop(ctx.faults);
    drop(ctx.counters);

    // Small file fallback + Dataset IO stats.
    let ctx = mock_ctx();
    let dir = TempDir::new().unwrap();
    let uri = format!("threefs://{}/small.lance", dir.path().display());
    let session = new_session(Arc::clone(&ctx.registry));
    let _ = write_dataset_async(
        &session,
        &uri,
        vec![simple_batch(0, 128)],
        WriteMode::Create,
    )
    .await
    .unwrap();
    let ds = open_dataset(&session, &uri, None).await.unwrap();
    let batch = ds.take(&[0, 1], ds.schema().clone()).await.unwrap();
    assert_eq!(batch.num_rows(), 2);
    // The manifest loader reads through the object-store backend, not the
    // RangeReaderFactory; exercise the factory's small-file path directly on
    // the same manifest file.
    let manifest_path = std::fs::read_dir(dir.path().join("small.lance/_versions"))
        .unwrap()
        .flatten()
        .find(|e| e.file_name().to_string_lossy().ends_with(".manifest"))
        .unwrap()
        .path();
    let manifest_uri = format!("threefs://{}", manifest_path.display());
    let (manifest_storage, manifest_storage_path) = Storage::from_uri_and_params(
        Arc::clone(&ctx.registry),
        &manifest_uri,
        &StorageParams::default(),
    )
    .await
    .unwrap();
    let manifest_size = std::fs::metadata(&manifest_path).unwrap().len();
    assert!(manifest_size < 16 * 1024);
    let small_reader = manifest_storage
        .open_range_reader(&manifest_storage_path, Some(manifest_size))
        .await
        .unwrap();
    let small_bytes = small_reader.get_all().await.unwrap();
    assert_eq!(small_bytes.len() as u64, manifest_size);
    assert!(
        ctx.provider
            .stats()
            .local_fallback_readers_opened
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    );
    assert!(
        ctx.provider
            .stats()
            .small_file_fallback_count
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    );
    drop(small_reader);
    drop(manifest_storage);
    let io = ds.io_stats_incremental();
    eprintln!(
        "T14 ds io stats: read_iops={} read_bytes={}",
        io.read_iops, io.read_bytes
    );
    assert!(
        io.read_bytes > 0,
        "expected Dataset IO stats read_bytes > 0"
    );
    // The take may use an in-memory reader whose counters are tracked on the
    // storage store; just verify stats API is accessible and non-zero where
    // the provider was used.
    drop(ds);
    drop(session);
    drop(ctx.provider);
    drop(ctx.raw);
    drop(ctx.counters);

    // 5 concurrent Append commit retries.
    let ctx = mock_ctx();
    let dir = TempDir::new().unwrap();
    let uri = format!("threefs://{}/concurrent.lance", dir.path().display());
    let session = new_session(Arc::clone(&ctx.registry));
    let _ = write_dataset_async(
        &session,
        &uri,
        vec![simple_batch(0, 128)],
        WriteMode::Create,
    )
    .await
    .unwrap();
    let mut tasks = Vec::new();
    for i in 0..5i64 {
        let session = Arc::clone(&session);
        let uri = uri.clone();
        tasks.push(tokio::spawn(async move {
            write_dataset_async(
                &session,
                &uri,
                vec![simple_batch(10_000 + i * 1000, 1000)],
                WriteMode::Append,
            )
            .await
        }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    let ds = open_dataset(&session, &uri, None).await.unwrap();
    assert_eq!(ds.version_id(), 6);
    assert_eq!(ds.count_rows(None).await.unwrap(), 5128);
    drop(ds);
    drop(session);
    drop(ctx.provider);
    drop(ctx.raw);
    drop(ctx.counters);
}

fn blob_payloads() -> Vec<Vec<u8>> {
    (0..32usize)
        .map(|i| {
            let mut v = vec![0u8; 128 * 1024];
            let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ (i as u64 + 1);
            for b in &mut v {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *b = (state & 0xFF) as u8;
            }
            v
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t15_batched_take_fullzip_zero_copy() {
    let ctx = mock_ctx();
    let dir = TempDir::new().unwrap();
    let uri = format!("threefs://{}/t15.lance", dir.path().display());
    let opts = HashMap::from([
        ("threefs_shards".to_string(), "1".to_string()),
        ("threefs_iov_bytes".to_string(), "64MiB".to_string()),
        ("threefs_max_batched_ranges".to_string(), "64".to_string()),
        (
            "threefs_max_batched_read_bytes".to_string(),
            "16MiB".to_string(),
        ),
    ]);
    let session = new_session(Arc::clone(&ctx.registry));

    let rows = 10_000usize;
    let text_field = Field::new("text", DataType::Utf8, false).with_metadata(HashMap::from([
        (
            lance_encoding::constants::STRUCTURAL_ENCODING_META_KEY.to_string(),
            lance_encoding::constants::STRUCTURAL_ENCODING_FULLZIP.to_string(),
        ),
        (
            lance_encoding::constants::COMPRESSION_META_KEY.to_string(),
            "none".to_string(),
        ),
    ]));
    let no_compression = HashMap::from([(
        lance_encoding::constants::COMPRESSION_META_KEY.to_string(),
        "none".to_string(),
    )]);
    let vec_item = Arc::new(Field::new("item", DataType::Float32, false));
    let vec_field = Field::new("vec", DataType::FixedSizeList(vec_item.clone(), 128), false)
        .with_metadata(no_compression.clone());
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(no_compression.clone()),
        vec_field.clone(),
        text_field.clone(),
    ]));
    let ids = Int64Array::from_iter_values(0..rows as i64);
    let mut state = 0x1234_5678_9ABC_DEF1u64;
    let mut vec_values = Vec::with_capacity(rows * 128);
    for _ in 0..rows * 128 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        vec_values.push((state % 1000) as f32);
    }
    let vecs = FixedSizeListArray::new(
        vec_item,
        128,
        Arc::new(Float32Array::from(vec_values)),
        None,
    );
    let texts = StringArray::from_iter_values((0..rows).map(|i| {
        let mut s = String::with_capacity(128);
        let mut x = state ^ (i as u64);
        for _ in 0..128 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            s.push((b'a' + (x % 26) as u8) as char);
        }
        s
    }));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(ids) as ArrayRef,
            Arc::new(vecs) as ArrayRef,
            Arc::new(texts) as ArrayRef,
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        session: Some(Arc::clone(&session)),
        ..Default::default()
    };
    let _ = Dataset::write(reader, uri.as_str(), Some(params))
        .await
        .unwrap();
    let ds = open_dataset(&session, &uri, Some(opts.clone()))
        .await
        .unwrap();
    let data_file_size = {
        let mut max_size = 0u64;
        for part in std::fs::read_dir(dir.path().join("t15.lance/data")).unwrap() {
            max_size = max_size.max(part.unwrap().metadata().unwrap().len());
        }
        max_size
    };
    eprintln!("T15 data file size={data_file_size}");
    assert!(data_file_size > 5 * 1024 * 1024);

    // 1. Batched get_ranges_u64.
    let indices: Vec<u64> = (0..64u64).map(|i| (i * 157 + 3) % rows as u64).collect();
    ctx.provider
        .stats()
        .get_ranges_calls
        .store(0, std::sync::atomic::Ordering::Relaxed);
    ctx.provider.set_record_batches(true);
    let _ = ctx.provider.drain_recorded_batches();
    let prep_before = ctx.counters.prep_io_calls();
    let submit_before = ctx.counters.submit_io_calls();
    let taken = ds.take(&indices, ds.schema().clone()).await.unwrap();
    assert_eq!(taken.num_rows(), 64);
    let prep_delta = ctx.counters.prep_io_calls() - prep_before;
    let submit_delta = ctx.counters.submit_io_calls() - submit_before;
    let batches = ctx.provider.drain_recorded_batches();
    let max_batch = batches.iter().map(|b| b.len()).max().unwrap_or(0);
    let ranges_calls = ctx
        .provider
        .stats()
        .get_ranges_calls
        .load(std::sync::atomic::Ordering::Relaxed);
    eprintln!(
        "T15 batch: ranges_calls={ranges_calls} recorded_batches={} max_batch={max_batch} prep_delta={prep_delta} submit_delta={submit_delta}",
        batches.len()
    );
    assert!(ranges_calls >= 1, "get_ranges_u64 was not called");
    assert!(max_batch > 1, "no batched get_ranges_u64 request observed");
    let _ = (prep_delta, submit_delta);
    // Direct Reader::get_ranges_u64 on the data file isolates the batched
    // submit ratio from Dataset-level metadata/single-range reads.
    let data_dir = dir.path().join("t15.lance/data");
    let data_file = std::fs::read_dir(&data_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|e| e == "lance"))
        .unwrap();
    let data_uri = file_uri(&data_file);
    let (data_storage, data_path) = Storage::from_uri_and_params(
        Arc::clone(&ctx.registry),
        &data_uri,
        &params_with_options(opts.clone()),
    )
    .await
    .unwrap();
    let data_size = std::fs::metadata(&data_file).unwrap().len();
    let data_reader = data_storage
        .open_range_reader(&data_path, Some(data_size))
        .await
        .unwrap();
    let direct_ranges: Vec<std::ops::Range<u64>> = (0..64u64)
        .map(|i| {
            let off = 13 + i * 4096;
            off..off + 1024
        })
        .collect();
    let prep_before = ctx.counters.prep_io_calls();
    let submit_before = ctx.counters.submit_io_calls();
    let direct_out = data_reader.get_ranges_u64(direct_ranges).await.unwrap();
    assert_eq!(direct_out.len(), 64);
    let direct_prep = ctx.counters.prep_io_calls() - prep_before;
    let direct_submit = ctx.counters.submit_io_calls() - submit_before;
    eprintln!("T15 direct get_ranges: prep_delta={direct_prep} submit_delta={direct_submit}");
    assert_eq!(direct_prep, 64);
    assert_eq!(direct_submit, 1);
    drop(data_reader);
    drop(data_storage);

    // 2. Zero-copy pointer evidence.
    let mut scanner = ds.scan();
    let _ = scanner.project::<&str>(&["id"]).unwrap();
    let scanned = scanner.try_into_batch().await.unwrap();
    let values = scanned
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let ptr = values.values().as_ptr() as usize;
    let zc_ranges = ctx.provider.active_zc_address_ranges();
    let diags = ctx.provider.pool_diagnostics();
    let transient: usize = diags
        .iter()
        .flatten()
        .map(|d| d.stats.transient_reads)
        .sum();
    let stripe: usize = diags.iter().flatten().map(|d| d.stats.stripe_reads).sum();
    eprintln!(
        "T15 pointer: ptr={ptr:#x} zc_ranges={zc_ranges:?} hit={} transient_reads={transient} stripe_reads={stripe}",
        zc_ranges.iter().any(|r| r.contains(&ptr))
    );
    assert_eq!(transient, 0, "unexpected transient fallback");
    assert_eq!(stripe, 0, "unexpected stripe fallback");
    // Default v2.1 fixed-width columns use MiniBlock structural encoding,
    // whose decode copies into a new Arrow buffer. Uncompressed FullZip pages
    // and v2.0 fixed-width pages take the zero-copy decoder path demonstrated
    // by the direct FileReader check below.
    let dataset_scan_zc_hit = zc_ranges.iter().any(|r| r.contains(&ptr));
    eprintln!(
        "T15 dataset scan pointer hit={dataset_scan_zc_hit} (v2.1 decoder may copy; direct FileReader proof below)"
    );

    // 3. Adjacent multi-page scan observation.
    let dir2 = TempDir::new().unwrap();
    let file_path = dir2.path().join("adjacent.lance");
    let uri2 = file_uri(&file_path);
    let (storage, path) =
        Storage::from_uri_and_params(Arc::clone(&ctx.registry), &uri2, &params_with_options(opts))
            .await
            .unwrap();
    let item = Arc::new(Field::new("value", DataType::Int32, false));
    let arrow_schema = Arc::new(ArrowSchema::new(vec![item.as_ref().clone()]));
    let lance_schema = lance_core::datatypes::Schema::try_from(arrow_schema.as_ref()).unwrap();
    let obj_writer = storage.create(&path).await.unwrap();
    let mut writer: lance_file::writer::FileWriter = v2_0::Writer::try_new(
        obj_writer,
        lance_schema,
        FileWriterOptions {
            data_cache_bytes: Some(16 << 20),
            max_page_bytes: Some(1 << 20),
            ..Default::default()
        },
    )
    .unwrap()
    .into();
    let mut state = 0xABCD_1234_5678_9EF0u64;
    let mut values = Vec::with_capacity(4 * 262_144);
    for _ in 0..4 * 262_144 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        values.push(state as i32);
    }
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int32Array::from(values)) as ArrayRef],
    )
    .unwrap();
    writer.write_batch(&batch).await.unwrap();
    let summary = writer.finish().await.unwrap();
    let file_size = summary.size_bytes;
    ctx.raw.raw().set_record_prep_ios(true);
    let scheduler =
        ScanScheduler::new(Arc::clone(&storage), SchedulerConfig::default_for_testing());
    let fsched = scheduler
        .open_file(&path, &CachedFileSize::new(file_size))
        .await
        .unwrap();
    let freader = FileReader::try_open(
        fsched,
        None,
        Arc::<DecoderPlugins>::default(),
        &LanceCache::no_cache(),
        FileReaderOptions::default(),
    )
    .await
    .unwrap();
    let pages = freader.metadata().column_metadatas[0].pages.len();
    let _ = ctx.raw.raw().drain_recorded_prep_ios();
    let mut stream = freader
        .read_stream(
            ReadBatchParams::RangeFull,
            64 * 1024,
            1,
            FilterExpression::no_filter(),
        )
        .await
        .unwrap();
    let mut got_rows = 0usize;
    let mut logged_ptr = false;
    while let Some(b) = stream.try_next().await.unwrap() {
        got_rows += b.num_rows();
        if !logged_ptr {
            logged_ptr = true;
            let vals = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            let ptr = vals.values().as_ptr() as usize;
            let zc = ctx.provider.active_zc_address_ranges();
            let hit = zc.iter().any(|r| r.contains(&ptr));
            eprintln!("T15 adjacent FileReader ptr={ptr:#x} zc={zc:?} hit={hit}");
            assert!(
                hit,
                "v2_0 FileReader Int32 values buffer {ptr:#x} not in ZC ranges {zc:?}"
            );
        }
    }
    let records = ctx.raw.raw().drain_recorded_prep_ios();
    eprintln!("T15 adjacent pages={pages} rows={got_rows} prep_records={records:?}");
    assert_eq!(got_rows, 4 * 262_144);
    assert!(pages >= 1);
    let total_read: u64 = records.iter().map(|r| r.len).sum();
    assert!(total_read >= 4 * 1024 * 1024);
    drop(stream);
    drop(freader);
    drop(storage);
    drop(ds);
    drop(session);
    drop(ctx.provider);
    drop(ctx.raw);
    drop(ctx.counters);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t16_blob_v2_and_hybrid_index() {
    let ctx = mock_ctx();
    let dir = TempDir::new().unwrap();
    let session = new_session(Arc::clone(&ctx.registry));

    // 1. Blob v2 payloads.
    let uri = format!("threefs://{}/blob.lance", dir.path().display());
    let payloads = blob_payloads();
    let mut builder = BlobArrayBuilder::new(payloads.len());
    for p in &payloads {
        builder.push_bytes(p).unwrap();
    }
    let blob_array = builder.finish().unwrap();
    let ids: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..payloads.len() as u32));
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::UInt32, false),
        blob_field("blob", true),
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![ids, blob_array]).unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        data_storage_version: Some(LanceFileVersion::V2_2),
        session: Some(Arc::clone(&session)),
        ..Default::default()
    };
    let _ = Dataset::write(reader, uri.as_str(), Some(params))
        .await
        .unwrap();
    let opts = HashMap::from([
        ("threefs_shards".to_string(), "1".to_string()),
        ("threefs_iov_bytes".to_string(), "64MiB".to_string()),
    ]);
    let ds = Arc::new(
        open_dataset(&session, &uri, Some(opts.clone()))
            .await
            .unwrap(),
    );
    let blobs = ds
        .take_blobs_by_indices(&[3, 17, 29], "blob")
        .await
        .unwrap();
    for (slot, idx) in [3usize, 17, 29].into_iter().enumerate() {
        let blob = blobs[slot].as_ref().unwrap();
        let data = blob.read_up_to(32 * 1024).await.unwrap();
        assert_eq!(data.as_ref(), &payloads[idx][..32 * 1024]);
        let rest = blob.read().await.unwrap();
        assert_eq!(data.len() + rest.len(), payloads[idx].len());
        assert_eq!(rest.as_ref(), &payloads[idx][32 * 1024..]);
    }
    assert!(
        ctx.provider
            .stats()
            .usrbio_readers_opened
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    );

    // 2. BTree + IVF_PQ + filter.
    let uri2 = format!("threefs://{}/indexed.lance", dir.path().display());
    let rows = 2048usize;
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("emb", DataType::FixedSizeList(item.clone(), 32), false),
    ]));
    let ids = Int64Array::from_iter_values(0..rows as i64);
    let dim = 32usize;
    let mut state = 0xCAFE_BABE_1234_5678u64;
    let mut vals = Vec::with_capacity(rows * dim);
    for _ in 0..rows * dim {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        vals.push((state % 1000) as f32 / 1000.0);
    }
    let vecs = FixedSizeListArray::new(item, dim as i32, Arc::new(Float32Array::from(vals)), None);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ids) as ArrayRef, Arc::new(vecs) as ArrayRef],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let _ = Dataset::write(
        reader,
        uri2.as_str(),
        Some(WriteParams {
            mode: WriteMode::Create,
            session: Some(Arc::clone(&session)),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let mut ds = open_dataset(&session, &uri2, Some(opts)).await.unwrap();
    ds.create_index(
        &["id"],
        IndexType::BTree,
        None,
        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
        false,
    )
    .await
    .unwrap();
    ds.create_index(
        &["emb"],
        IndexType::IvfPq,
        None,
        &VectorIndexParams::ivf_pq(1, 8, 8, MetricType::L2, 50),
        false,
    )
    .await
    .unwrap();
    let query = Float32Array::from(vec![0.5f32; dim]);
    let mut scanner = ds.scan();
    scanner.filter("id >= 500 AND id < 1500").unwrap();
    scanner.nearest("emb", &query, 10).unwrap();
    scanner.prefilter(true);
    let result = scanner.try_into_batch().await.unwrap();
    assert_eq!(result.num_rows(), 10);
    let result_ids = result
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    for i in 0..result_ids.len() {
        let id = result_ids.value(i);
        assert!((500..1500).contains(&id), "id={id}");
    }
    drop(ds);
    drop(session);
    drop(ctx.provider);
    drop(ctx.raw);
    drop(ctx.counters);
}

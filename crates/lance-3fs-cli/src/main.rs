// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{
    ArrayRef, FixedSizeListArray, Float32Array, Int64Array, RecordBatch, RecordBatchIterator,
};
use arrow_schema::{DataType, Field, Schema};
use hf3fs_usrbio_sys::{
    DlopenRawUsrBio, MockRawUsrBio, NormalizedUsrBio, UsrBioSys, resolve_3fs_mount_point,
};
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance::session::Session;
use lance_3fs::{ThreeFsConfig, ThreeFsStorageProvider, register_threefs_provider};

fn shm_avail() -> Option<u64> {
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c"/dev/shm".as_ptr(), &mut st) };
    (rc == 0).then(|| (st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

fn rlimit_nofile() -> Option<u64> {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) };
    (rc == 0).then_some(rl.rlim_cur)
}

fn probe(args: &[String]) -> i32 {
    let mut path: Option<PathBuf> = None;
    let mut lib_path: Option<PathBuf> = None;
    let mut require = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--path" if i + 1 < args.len() => {
                path = Some(PathBuf::from(&args[i + 1]));
                i += 1;
            }
            "--lib-path" if i + 1 < args.len() => {
                lib_path = Some(PathBuf::from(&args[i + 1]));
                i += 1;
            }
            "--require-3fs" => require = true,
            _ => {}
        }
        i += 1;
    }
    let lib_loaded = match DlopenRawUsrBio::load(lib_path.as_deref()) {
        Ok(lib) => {
            println!("[INFO] 3FS shared library: loaded");
            println!("[INFO] abi_generation: {}", lib.abi_generation().as_str());
            true
        }
        Err(e) => {
            println!("[INFO] 3FS shared library: not found (expected on non-3FS hosts): {e}");
            println!("[INFO] abi_generation: none");
            false
        }
    };
    let mut path_on_3fs = None;
    if let Some(p) = &path {
        match resolve_3fs_mount_point(p) {
            Ok(mp) => {
                println!(
                    "[INFO] path {} is on 3FS mount {}",
                    p.display(),
                    mp.display()
                );
                path_on_3fs = Some(true);
            }
            Err(e) => {
                println!("[INFO] path {} is not on 3FS: {e}", p.display());
                path_on_3fs = Some(false);
            }
        }
    }
    println!(
        "[INFO] /dev/shm available bytes: {}",
        shm_avail()
            .map(|v| v.to_string())
            .unwrap_or_else(|| "unknown".into())
    );
    println!(
        "[INFO] RLIMIT_NOFILE soft: {}",
        rlimit_nofile()
            .map(|v| v.to_string())
            .unwrap_or_else(|| "unknown".into())
    );
    let cfg = ThreeFsConfig::default();
    println!(
        "[INFO] default ThreeFsConfig: shards={} iov_bytes={} ior_entries={} reaper_poll_ms={}",
        cfg.shards, cfg.iov_bytes, cfg.ior_entries, cfg.reaper_poll_ms
    );
    if require && (!lib_loaded || path_on_3fs == Some(false)) {
        return 1;
    }
    0
}

fn make_batch(rows: usize) -> Result<RecordBatch, String> {
    let id_field = Arc::new(Field::new("id", DataType::Int64, false));
    let item_field = Arc::new(Field::new("item", DataType::Float32, false));
    let vector_field = Arc::new(Field::new(
        "vec",
        DataType::FixedSizeList(item_field.clone(), 128),
        false,
    ));
    let schema = Arc::new(Schema::new(vec![
        id_field.as_ref().clone(),
        vector_field.as_ref().clone(),
    ]));
    let ids: Int64Array = (0..rows as i64).collect();
    let values: Vec<f32> = (0..rows * 128).map(|i| (i % 17) as f32).collect();
    let values = Float32Array::from(values);
    let vecs = FixedSizeListArray::new(item_field, 128, Arc::new(values), None);
    RecordBatch::try_new(
        schema,
        vec![Arc::new(ids) as ArrayRef, Arc::new(vecs) as ArrayRef],
    )
    .map_err(|e| e.to_string())
}

async fn bench(args: &[String]) -> Result<(), String> {
    let mut uri: Option<String> = None;
    let mut mock = false;
    let mut rows: usize = 8192;
    let mut take_batch: usize = 256;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--uri" if i + 1 < args.len() => {
                uri = Some(args[i + 1].clone());
                i += 1;
            }
            "--mock" => mock = true,
            "--rows" if i + 1 < args.len() => {
                rows = args[i + 1]
                    .parse()
                    .map_err(|_| "invalid --rows".to_string())?;
                i += 1;
            }
            "--take-batch" if i + 1 < args.len() => {
                take_batch = args[i + 1]
                    .parse()
                    .map_err(|_| "invalid --take-batch".to_string())?;
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }

    let tempdir = if mock && uri.is_none() {
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        uri = Some(format!("threefs://{}/bench.lance", dir.path().display()));
        Some(dir)
    } else {
        None
    };
    let uri = uri.ok_or_else(|| "bench requires --uri or --mock".to_string())?;
    let _stash = (mock, &tempdir);

    let provider = if mock {
        let raw = MockRawUsrBio::new();
        let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
        Arc::new(ThreeFsStorageProvider::with_mock(sys))
    } else {
        Arc::new(ThreeFsStorageProvider::new())
    };
    let registry = lance_io::storage::StorageRegistry::default();
    register_threefs_provider(&registry, Arc::clone(&provider));
    let session = Arc::new(Session::new(
        64 * 1024 * 1024,
        32 * 1024 * 1024,
        Arc::new(registry),
    ));

    let dataset = if tempdir.is_some() {
        let batch = make_batch(rows)?;
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        Dataset::write(
            reader,
            uri.as_str(),
            Some(WriteParams {
                mode: WriteMode::Create,
                session: Some(Arc::clone(&session)),
                ..Default::default()
            }),
        )
        .await
        .map_err(|e| e.to_string())?
    } else {
        lance::dataset::builder::DatasetBuilder::from_uri(uri.as_str())
            .with_session(Arc::clone(&session))
            .load()
            .await
            .map_err(|e| e.to_string())?
    };

    let start = Instant::now();
    let scanned = dataset
        .scan()
        .try_into_batch()
        .await
        .map_err(|e| e.to_string())?;
    let scan_elapsed = start.elapsed();
    println!(
        "[BENCH] scan rows={} elapsed_ms={:.3}",
        scanned.num_rows(),
        scan_elapsed.as_secs_f64() * 1000.0
    );

    let n = dataset.count_rows(None).await.map_err(|e| e.to_string())?;
    let k = take_batch.min(n);
    let indices: Vec<u64> = (0..k).map(|i| (i * 7919 % n.max(1)) as u64).collect();
    let start = Instant::now();
    let taken = dataset
        .take(&indices, dataset.schema().clone())
        .await
        .map_err(|e| e.to_string())?;
    let take_elapsed = start.elapsed();
    println!(
        "[BENCH] take rows={} elapsed_ms={:.3}",
        taken.num_rows(),
        take_elapsed.as_secs_f64() * 1000.0
    );
    let stats = dataset.io_stats_incremental();
    println!(
        "[BENCH] io read_iops={} read_bytes={} write_iops={} written_bytes={}",
        stats.read_iops, stats.read_bytes, stats.write_iops, stats.written_bytes
    );
    let diags = provider.pool_diagnostics();
    println!(
        "[BENCH] pools={} zc_ranges={:?}",
        diags.len(),
        provider.active_zc_address_ranges().len()
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = match args.first().map(String::as_str) {
        Some("probe") => probe(&args[1..]),
        Some("bench") => match bench(&args[1..]).await {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("bench failed: {e}");
                1
            }
        },
        _ => {
            eprintln!("usage: lance-3fs-bench <probe|bench> [options]");
            2
        }
    };
    std::process::exit(code);
}

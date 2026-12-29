# lance-3fs

**Zero-copy RDMA storage connector for [Lance](https://github.com/lance-format/lance) on [DeepSeek 3FS](https://github.com/deepseek-ai/3FS) (`USRBIO`).**

> **Incubation Status**: `lance-3fs` is designed and structured as an incubating subproject candidate for the [`lance-format`](https://github.com/lance-format) ecosystem.

`lance-3fs` registers the `threefs://` URI scheme in Lance, pairing **POSIX/FUSE atomic metadata commits** with **3FS `USRBIO` user-space shared-memory ring I/O**. By bypassing kernel FUSE data copies, issuing 64 MiB whole-page reads, and coalescing scattered random-access ranges into batched ring submissions, `lance-3fs` reaches **2,710 MiB/s** (~91% of 25 GbE line rate / ~97% of measured `ib_write_bw` RDMA peak), accelerates random batched `Take` by **up to 3.03x**, and cuts sequential-scan client CPU usage by **up to 69%** compared to FUSE.

## Key Features

* **Dual-Plane Storage Architecture**
  * **Control Plane & Writes**: Backed by `object_store::local::LocalFileSystem` rooted at `/` over the 3FS FUSE mount, using staged writes + atomic hard-link (`PutMode::Create`) semantics for MVCC manifest commits, listings, and sub-16 KiB metadata files.
  * **Read Data Plane**: Backed by a custom `RangeReaderFactory` (`lance-format/lance#13938`, merged) and batched `Reader::get_ranges_u64` (`lance-format/lance#14059`, pending merge on `feat/reader-batch-ranges`) driving sharded 3FS `USRBIO` submission/completion rings.

* **Zero-Copy Buffer Pipeline & Deadlock-Free Dual-Zone Arena**
  * Each shard manages a 4 KiB page-aligned `Hf3fsIov` split into a **Zero-Copy Zone** (75%, 48 MiB default) and a **Transient Bounce Zone** (25%, 16 MiB default).
  * Reads fitting the zero-copy zone wrap RDMA-populated pages directly via `Bytes::from_owner(IovSliceLease)` with per-slice compact `ExtentRegistration` (tail padding `< 4 KiB`, well within Lance's `12 KiB` `MAX_READ_PADDING` compact budget). This eliminates kernel-to-user FUSE copies for all USRBIO data-plane reads (files `>= threefs_min_usrbio_file_size`; smaller files and ETag-verified reads use the FUSE fallback) and enables end-to-end zero user-space `memcpy` into Lance uncompressed `FullZip` and v2.0 Arrow buffers, while guaranteeing zero cross-batch deadlocks when downstream consumers retain `RecordBatch` slices.[^zc-note]

* **Cancellation-Safe DMA Lifecycle (Zero Use-After-Free)**
  * `InFlightSlab` retains exclusive ownership of in-flight `Hf3fsIov` page leases and registered file descriptors until the dedicated OS Reaper thread harvests the hardware CQE—even if the caller's Tokio future is cancelled (`tokio::select!` / timeout) or a mid-batch `prep_io` / `submit_ios` call fails.

* **3FS `main` & `vnext` Dual-ABI Auto-Detection**
  * **Zero build-time dependency** on 3FS C++ headers or RDMA libraries. Loads `libhf3fs_api_shared.so` lazily at runtime via `dlopen`.
  * Automatically detects **3FS `main`** (`hf3fs_usrbio.h`) vs. **3FS `vnext`** (`hf3fs_fuse_io.h`), adapting to `vnext` no-dup `hf3fs_reg_fd` semantics, `HF3FS_IOC_GET_MAGIC_NUM` mount verification, `HF3FS_IOR_STRICT_BATCH`, and `fd-reg` (`memfd`) `/dev/shm` budget exemption.

* **PyTorch `DataLoader` (`spawn`) & Fork-Safety Guard**
  * Full `PidGuard` protection prevents child processes created via `fork()` from corrupting or `shm_unlink`-ing parent `/dev/shm` rings on `Drop`.
  * Ships with `ThreeFsBatchDataset`, a pickle-safe Python wrapper implementing PyTorch `__getitems__` to turn mini-batch sampling into batched `USRBIO` ring submissions across persistent `spawn` workers.

* **100% Hardware-Free CI & Fault-Injection Simulator**
  * Includes `MockRawUsrBio` with `MAP_SHARED` cross-process counters, out-of-order CQE shuffling, short-read/errno injection, and 5,000-round cancellation chaos tests—compiling and passing on standard Linux runners without 3FS or RDMA hardware.

[^zc-note]: **Decoder-level zero-copy scope**: For ranges served by the zero-copy zone, `USRBIO` shared memory → `Bytes` is zero-copy across all column types and file versions (larger ranges or zero-copy zone contention fall back to a transient/stripe copy path). From `Bytes` → final Arrow `Array` buffers, uncompressed `FullZip` pages and v2.0 fixed-width pages preserve end-to-end zero-copy pointer pass-through, whereas Lance's default v2.1 `MiniBlock` structural decoder currently unpacks fixed-width blocks into a newly allocated Arrow buffer.

## Architecture

```text
                PyTorch DataLoader (spawn workers)  /  Rust Lance Dataset
                                           │
                        threefs:///mnt/3fs/datasets/pretrain.lance
                                           │
                  ┌────────────────────────┴────────────────────────┐
                  ▼                                                 ▼
 [Control Plane & Writes: FUSE / POSIX]           [Read Data Plane: ThreeFsRangeReaderFactory]
 • Atomic Manifest Commits (PutMode::Create)      • Whole-page reads (max_iop_size = 64 MiB)
 • List / Head / Delete / Write Fragments         • Batched Take (64 ranges / 16 MiB per batch)
 • Auto-fallback for <16 KiB files & ETag reads   • coalesce_block_size = 0 (zero gap amplification)
                                                                    │
                                                                    ▼
                                                          ThreeFsUsrBioReader
                                               (PidGuard + SingleFlight RegisteredFdCache)
                                                                    │
                                                   get_range_u64 / get_ranges_u64
                                                                    │
                                                                    ▼
                                                 UsrBioReactorPool (Sharded IOV + IOR)
                                        ┌───────────────────────────┴───────────────────────────┐
                                        │ • IovPageArena: 48 MiB Zero-Copy + 16 MiB Transient   │
                                        │ • RingSlotSemaphore: Multi-batch concurrent in-flight │
                                        │ • Submitter: locked prep_io × N -> 1 submit_ios/batch │
                                        │ • Reaper Thread: CLOCK_REALTIME wait + non-block drain│
                                        │   (Holds lease in InFlightSlab until CQE -> 0 DMA UAF)│
                                        └───────────────────────────┬───────────────────────────┘
                                                                    ▼
                                                  Bytes::from_owner(IovSliceLease)
                                           (64B-aligned, compact ExtentRegistration -> Arrow)
```

## Benchmarks (3FS `vnext` + 25G eRDMA)

Measured on a 5-node Alibaba Cloud `ecs.c9i.4xlarge` cluster (16 vCPU, 32 GiB RAM, Ubuntu 24.04.5 LTS, kernel `6.8.0-151-generic`, 25 Gbps eRDMA `compat_mode=Y` RoCEv2):

* **Topology**: 1 Client (`hf3fs_fuse_main` + benchmark driver), 3 Storage nodes (ESSD AutoPL, 16 CR chains / 48 targets `SERVING-UPTODATE`), 1 Meta node (`mgmtd` + `meta` + FoundationDB 7.1.11).
* **3FS Version**: `deepseek-ai/3FS` **`vnext`** (`20e7166e`, Clang 18 release build).
* **Datasets**:
  * `wide_big_ds`: 524,288 rows × `FixedSizeList<Float32, 1024>` (`vec`, 2.0 GiB column payload) + 4 KiB/row payload column (2.0 GiB) across 32 files (32 MiB pages, 4.1 GiB total on disk).
  * `blob_big_ds`: 32 rows × 32 MiB binary payload across 32 files (1.0 GiB column payload, 1.1 GiB total on disk).
* **Protocol**: Cold OS page caches (`drop_caches=3` on client and all 3 storage nodes before every run), 32 USRBIO shards × 64 MiB IOV, median of 3 fresh-process runs, `/dev/shm` residual after 48 runs = **0 KB**.

### End-to-End Throughput, Latency & Client CPU

| Workload | 3FS `vnext` FUSE (`file://`) | `lance-3fs` (`threefs://`) | Speedup vs. FUSE | Process Client CPU (`FUSE` → `lance-3fs`)[^cpu-note] |
| :--- | :--- | :--- | :--- | :--- |
| **`wide_big_vec_scan`** (2.0 GiB stream) | 1,340.6 MiB/s (1,527.0 ms) | **2,709.7 MiB/s** (**755.8 ms**) | **2.02x** | 3,116 ms → **966 ms (-69%)** |
| **`blob_big_payload_scan`** (1.0 GiB stream) | 1,285.4 MiB/s (796.0 ms) | **2,267.0 MiB/s** (**451.7 ms**) | **1.76x** | 2,654 ms → **1,610 ms (-39%)** |
| **`wide_big_take_1024`** (1,024 random rows) | 104.0 ms (101.6 µs/row) | **54.7 ms** (**53.5 µs/row**) | **1.90x** | 74 ms → 284 ms *(includes 2 GiB MR prewarm)* |
| **`wide_big_take_4096`** (4,096 random rows) | 348.0 ms (85.0 µs/row) | **115.0 ms** (**28.1 µs/row**) | **3.03x** | 165 ms → 336 ms *(includes 2 GiB MR prewarm)* |

> *Line-rate efficiency*: 2,709.7 MiB/s (~22.7 Gbps payload goodput) reaches **~91%** of nominal 25 GbE line rate and **~97%** of the measured raw `ib_write_bw -R` eRDMA ceiling (~2,787 MiB/s / 2,922.7 MB/s) on the same topology.

[^cpu-note]: **Process Client CPU accounting**: Measured via outer shell `time` (`user + sys` across the entire benchmark process lifetime). Each run spawns a fresh process where `lance-3fs` prewarms 32 shards (`2 GiB` `/dev/shm` allocation + eRDMA `ibv_reg_mr` page pinning + 32 Reaper threads) before the timed `Take` window. For short `Take` runs (`55–115 ms`), this one-time 2 GiB RDMA registration accounts for most of the ~170–210 ms whole-process CPU gap vs. FUSE (estimated ~200 ms fixed setup overhead), whereas in persistent `Session` / `DataLoader(persistent_workers=True)` deployments it is amortized once at startup. Moreover, FUSE `file://` offloads RDMA transport and data copies to the separate `hf3fs_fuse_main` daemon and kernel FUSE threads, which are not billed to the client process's `user + sys` time.

### Zero-Copy & Strict-Batch Ablation (`lance-3fs` on 3FS `vnext`)

| Workload | Default (`zero_copy=true`) | `--strict-batch` (`vnext`) | `--no-zero-copy` (`zero_copy=false`) | Impact of Disabling Zero-Copy |
| :--- | :--- | :--- | :--- | :--- |
| **`wide_big_vec_scan`** | **755.8 ms** / **966 ms CPU** | 760.1 ms / 928 ms CPU | 767.9 ms / 2,281 ms CPU | **+136% Client CPU** |
| **`blob_big_payload_scan`** | **451.7 ms** / **1,610 ms CPU** | 477.9 ms / 1,573 ms CPU | 474.0 ms / 2,367 ms CPU | **+47% Client CPU** |
| **`wide_big_take_4096`** | **115.0 ms** / 336 ms CPU | **110.8 ms** / 338 ms CPU | 156.3 ms / 384 ms CPU | **+35.9% Median Latency** |

## Quick Start

### Prerequisites & Source Layout

* **OS**: 64-bit Linux (x86_64 or aarch64).
* **Build Toolchain**: Rust `1.98+` (Edition 2024) and `protobuf-compiler` (`protoc`). No 3FS headers or RDMA libraries are required at compile time.
* **Sibling `lance` Checkout (Temporary Until PR-2 Merges)**: Because `lance-3fs` currently references `lance-core` and `lance-io` via sibling relative paths (`../lance/rust/...`) while batched range scheduling (`lance-format/lance#14059`) awaits merge into upstream `main`, clone both repositories side by side:

  ```bash
  mkdir -p lance-workspace && cd lance-workspace

  # 1. Clone upstream Lance with PR-1 (#13938) + PR-2 (#14059, branch feat/reader-batch-ranges)
  git clone https://github.com/lance-format/lance.git lance
  git -C lance fetch origin pull/14059/head:feat/reader-batch-ranges
  git -C lance checkout feat/reader-batch-ranges

  # 2. Clone lance-3fs next to `lance/`
  git clone https://github.com/gavin-ygy/lance-3fs.git lance-3fs
  cd lance-3fs
  ```

* **Runtime (Production 3FS Hosts)**:
  * A mounted 3FS FUSE filesystem (e.g., `/mnt/3fs`) and `libhf3fs_api_shared.so` (from 3FS `main` or `vnext`), discoverable via `threefs_lib_path`, `LANCE_3FS_LIB_PATH`, `LD_LIBRARY_PATH`, `/opt/3fs/lib/libhf3fs_api_shared.so`, or `/usr/local/lib/libhf3fs_api_shared.so`.
  * Ensure `/dev/shm` can fit `threefs_shards × threefs_iov_bytes` per worker process (default: `4 × 64 MiB = 256 MiB/process`; in Docker/Kubernetes, pass `--shm-size=2g` or enable 3FS `vnext` `iov_fd_register=true`).

### 1. Rust Usage

Add the dependencies to your `Cargo.toml` (paths are relative to your app crate; place it next to `lance/` and `lance-3fs/` inside `lance-workspace/`, or adjust the paths to your checkout location):

```toml
[dependencies]
lance = { path = "../lance/rust/lance", default-features = false }
lance-core = { path = "../lance/rust/lance-core" }
lance-io = { path = "../lance/rust/lance-io", default-features = false }
lance-3fs = { path = "../lance-3fs/crates/lance-3fs" }
futures = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Register `ThreeFsStorageProvider` into a Lance `StorageRegistry` and pass it to `Session`:

```rust
use std::sync::Arc;
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::session::Session;
use lance_3fs::{ThreeFsStorageProvider, register_threefs_provider};
use lance_io::storage::StorageRegistry;

#[tokio::main]
async fn main() -> lance_core::Result<()> {
    let registry = Arc::new(StorageRegistry::default());
    register_threefs_provider(&registry, Arc::new(ThreeFsStorageProvider::new()));

    let session = Arc::new(Session::new(
        64 * 1024 * 1024, // index cache
        32 * 1024 * 1024, // metadata cache
        registry,
    ));

    // Always use three slashes for absolute paths on the 3FS mount
    let ds = DatasetBuilder::from_uri("threefs:///mnt/3fs/datasets/corpus.lance")
        .with_session(session)
        .load()
        .await?;

    // Streaming scan (zero-copy leases return to the arena as batches are dropped)
    let mut stream = ds.scan().try_into_stream().await?;
    while let Some(batch) = stream.try_next().await? {
        println!("scanned batch with {} rows", batch.num_rows());
    }

    // Batched random access via Reader::get_ranges_u64 -> 1 USRBIO submit_ios per batch (<=64 ranges / 16 MiB)
    let sample = ds.take(&[1, 42, 1024, 65535], ds.schema().clone()).await?;
    println!("sampled {} rows", sample.num_rows());
    Ok(())
}
```

### 2. Python & PyTorch `DataLoader` Usage

`pylance-3fs` uses Lance's native lockstep `PyCapsule` provider interface (`lance_storage_provider.v<VERSION>`), preserving full `RangeReaderFactory` + `get_ranges_u64` capabilities. Both `pylance` and `pylance-3fs` must be built from the sibling `../lance` checkout using the same Rust toolchain and `lance-io` feature set:

```bash
python -m venv .venv && source .venv/bin/activate
# maturin >= 1.13 auto-installs the project's dev dependency group via `pip --group` (needs pip >= 25.1)
python -m pip install --upgrade pip
pip install "maturin>=1.7,<2" pyarrow numpy pytest torch

# Build upstream pylance and pylance-3fs in lockstep
(cd ../lance/python && maturin develop --locked)
maturin develop --locked
```

#### Interactive Read / Write

```python
import lance
import lance_3fs

# Inspect 3FS library availability, ABI generation (main/vnext), and /dev/shm budget
print(lance_3fs.probe_environment(path="/mnt/3fs"))

session = lance_3fs.make_threefs_session()
ds = lance.dataset(
    "threefs:///mnt/3fs/datasets/corpus.lance",
    session=session,
    storage_options={"threefs_shards": "8", "threefs_iov_bytes": "64MiB"},
)

table = ds.take([0, 128, 4096], columns=["id", "vec"])
```

#### Multi-Worker PyTorch Training (`multiprocessing_context="spawn"`)

3FS `USRBIO` shared-memory rings and RDMA memory registrations **cannot** be shared across `fork()`. Always use `multiprocessing_context="spawn"` with `ThreeFsBatchDataset`, which pickles only lightweight URI/config metadata and lazily initializes an isolated `USRBIO` pool inside each worker:

```python
import torch
from lance_3fs import ThreeFsBatchDataset

dataset = ThreeFsBatchDataset(
    "threefs:///mnt/3fs/datasets/corpus.lance",
    columns=["id", "vec"],
    storage_options={"threefs_shards": "4", "threefs_iov_bytes": "64MiB"},
)

# Implements batched random sampling via ThreeFsBatchDataset.__getitems__
loader = torch.utils.data.DataLoader(
    dataset,
    batch_size=128,
    num_workers=4,
    multiprocessing_context="spawn",
    persistent_workers=True,
)

for batch in loader:
    pass  # Each mini-batch issues coalesced ds.take() calls inside each worker
```

### 3. CLI Diagnostics & Benchmarking

```bash
# Probe host 3FS shared library, ABI generation (main vs. vnext), mount magic, and /dev/shm
cargo run --release -p lance-3fs-cli -- probe --path /mnt/3fs

# Run hardware-free local smoke benchmark against MockRawUsrBio
cargo run --release -p lance-3fs-cli -- bench --mock --rows 8192 --take-batch 256

# Benchmark a real 3FS dataset (modes: all | scan | take)
cargo run --release -p lance-3fs-cli -- bench \
  --uri threefs:///mnt/3fs/bench/wide_big_ds \
  --mode scan --project vec --shards 32 --iov-mb 64
```

## Configuration Reference (`storage_options`)

All 20 options supported by `ThreeFsConfig` can be passed via `storage_options` in Rust (`DatasetBuilder::with_storage_options`) or Python (`lance.dataset(..., storage_options={...})`):

| Option Key | Default | Description |
| :--- | :--- | :--- |
| `threefs_shards` | `4` | Number of lazily initialized `USRBIO` shards (`1..=128`) per `(mount_point, config)` pool. Use `16..=32` for high-concurrency scans/takes. |
| `threefs_iov_bytes` | `64MiB` | Per-shard `Hf3fsIov` size (`8MiB..=1GiB`, multiple of `4096`). Default splits into `48 MiB` Zero-Copy + `16 MiB` Transient. Set `>= 80MiB` for 64 MiB single-page zero-copy. |
| `threefs_ior_entries` | `2048` | Submission/completion ring capacity per shard (`16..=i32::MAX`, `>= threefs_max_batched_ranges`). |
| `threefs_max_iop_size` | `64MiB` | Maximum single physical read size advertised to Lance whole-page scheduler (`#13938`). |
| `threefs_max_batched_ranges` | `64` | Maximum ranges grouped into one `Reader::get_ranges_u64` / `submit_ios` sub-batch (`#14059`). |
| `threefs_max_batched_read_bytes` | `16MiB` | Maximum total bytes grouped into a single batched multi-range read. |
| `threefs_coalesce_block_size` | `0` | Scheduler gap-coalescing block size. `0` disables cross-gap merging so scattered `Take` ranges avoid read amplification and keep compact `ExtentRegistration`. |
| `threefs_io_parallelism` | `64` | Concurrent I/O parallelism reported to `lance-io` (`1..=4096`). |
| `threefs_prefers_lite_scheduler` | `false` | Hint `lance-io` (`BackendConfig::with_prefers_lite_scheduler`) to prefer the lightweight I/O scheduler over `ScanScheduler`. |
| `threefs_min_usrbio_file_size` | `16KiB` | Files smaller than this threshold bypass `USRBIO` and use local FUSE page cache via `open_local_fallback`. |
| `threefs_max_cached_fds` | `(RLIMIT_NOFILE/4).clamp(8, 1024)` | Maximum registered file descriptors retained in `RegisteredFdCache` (`>= 8`, auto-evicts idle entries on `EMFILE`/`ENFILE`). |
| `threefs_zero_copy` | `true` | Enable zero-copy `IovSliceLease` + compact `ExtentRegistration` fast path. |
| `threefs_strict_batch` | `false` | Pass `HF3FS_IOR_STRICT_BATCH` on 3FS `vnext` libraries (automatically ignored with a one-time log on `main`). |
| `threefs_fallback_pread_on_shm_exhausted` | `true` | Gracefully fall back to 64B-aligned `pread` if `/dev/shm` is exhausted (`ENOSPC`/`ENOMEM`/`EIO`) during lazy shard creation. |
| `threefs_fallback_non_3fs` | `false` | Fall back to local reader with a warning if target path is not on a 3FS mount (default `false` fails fast to catch misconfigured URIs). |
| `threefs_io_timeout` | `30s` | Threshold (`s` or `ms`) before Reaper logs a stalled in-flight RDMA I/O warning. |
| `threefs_reaper_poll_ms` | `500` | Reaper blocking wait interval in milliseconds (`1..=5000`; `0%` idle CPU via `sem_timedwait`). |
| `threefs_shutdown_drain_timeout_ms` | `5000` | Maximum milliseconds `Drop` waits for in-flight CQEs before detaching and quarantining `ShardCore` to prevent DMA UAF. |
| `threefs_numa_node` | `-1` | NUMA node affinity passed to `hf3fs_iovcreate` / `hf3fs_iorcreate4` (`-1` = system default). |
| `threefs_lib_path` | *(auto)* | Preferred candidate path to `libhf3fs_api_shared.so` tried first by `dlopen` (if loading fails, falls back through `LANCE_3FS_LIB_PATH`, system `LD_LIBRARY_PATH`, `/opt/3fs/lib`, and `/usr/local/lib`). |

## Repository Layout

```text
lance-3fs/
├── crates/
│   ├── hf3fs-usrbio-sys/     # Build-dep-free C ABI, dlopen loader (main & vnext), mountinfo/ioctl & MockRawUsrBio
│   ├── lance-3fs/            # Core connector: IovPageArena, RegisteredFdCache, UsrBioReactorPool, StorageProvider
│   └── lance-3fs-cli/        # `lance-3fs-bench` diagnostics (`probe`) and benchmark (`bench`) CLI
├── python/                   # Independent Cargo workspace for feature-lockstep PyO3 extension (`pylance-3fs`)
└── scripts/                  # One-command Aliyun 5-node 25G eRDMA + 3FS cluster benchmark & watchdog suite
```

## Development & Testing

All unit tests, 5,000-round cancellation chaos tests, `fork()` safety tests, Lance dataset E2E tests (MVCC concurrent append, 24 MiB whole-page scan, `FullZip` / v2.0 zero-copy pointer verification, Blob v2, BTree + IVF_PQ hybrid search), and Python tests run locally without 3FS hardware:

```bash
# Rust core & CLI gates
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Python lockstep extension gates
(cd python && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings)
pytest -v python/tests/test_threefs_dataset.py
python python/examples/pytorch_dataloader.py --mock
```

For reproducing the 5-node cloud benchmark, see [`scripts/README.md`](scripts/README.md).

## Upstream Status

`lance-3fs` builds on two upstream `lance-io` extension hooks in [`lance-format/lance`](https://github.com/lance-format/lance):

* **PR-1 ([`#13938`](https://github.com/lance-format/lance/pull/13938), Merged)**: `RangeReaderFactory` custom reader injection and `whole_page_reads` (`64 MiB` unchunked page reads).
* **PR-2 ([`#14059`](https://github.com/lance-format/lance/pull/14059), Pending Merge)**: Batched `Reader::get_ranges_u64` dual-threshold range scheduling (currently checked out via `pull/14059/head` / `feat/reader-batch-ranges`; relative path dependencies will switch to upstream `main` once merged).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
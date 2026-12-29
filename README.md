# lance-3fs

Lance storage connector for DeepSeek 3FS via USRBIO (user-space ring-based zero-copy I/O).

**Status**: Incubating Subproject candidate for `lance-format`.

## Overview

`lance-3fs` registers the `threefs://` URI scheme and splits I/O into two planes:

- **Control plane / writes**: `object_store::local::LocalFileSystem` rooted at `/`
  (`LocalFileSystem::new()`), with paths resolved against the 3FS FUSE mount, using
  `put_opts(PutMode::Create)` staged-file + hard-link semantics for atomic
  manifest publication.
- **Read data plane**: a custom `RangeReaderFactory` backed by 3FS USRBIO
  (`libhf3fs_api_shared.so`, loaded via `dlopen` at runtime). The connector
  provides zero-copy `Bytes::from_owner(IovSliceLease)` reads for ranges that fit
  the zero-copy region of a per-shard `IovPageArena`, with a bounded transient
  region as a deadlock-free fallback for larger or fragmented reads.

The crate has **zero build-time dependency** on 3FS C/RDMA headers or libraries.
Tests run against the deterministic `MockUsrBioSys` fault-injection simulator.

## Resource notes

- Default per-process USRBIO shared memory: `threefs_shards = 4` (lazily created)
  × `threefs_iov_bytes = 64 MiB` = **256 MiB / process**, allocated from
  `/dev/shm` (tmpfs) plus IB memory registration. In containers ensure the
  `/dev/shm` size is large enough; `statvfs("/dev/shm")` is only a soft
  pre-check and can race across multiple spawned worker processes.
- With `threefs_iov_bytes = 64 MiB`, the zero-copy region is 48 MiB and the
  transient region is 16 MiB. Single zero-copy reads up to 48 MiB are supported;
  configure `threefs_iov_bytes >= 80 MiB` if 64 MiB single-page zero-copy reads
  are required.

## Cloud benchmark suite

M4 Aliyun 5-node (25G eRDMA + 3FS) one-command benchmark scripts live in
[`scripts/`](scripts/README.md): `scripts/bench_3fs_cluster.sh` provisions (or
attaches to) the 5 nodes, enforces a 1–2h budget with a watchdog/auto-destroy,
creates/reuses ~2 GiB wide and ~1 GiB blob datasets, runs the comparison matrix,
and writes `raw.jsonl` / `summary.md` / fingerprints.

```bash
bash scripts/test_bench_3fs_cluster.sh   # local dry-run/mock smoke test
scripts/bench_3fs_cluster.sh --config scripts/bench_3fs_cluster.env.example plan
```

## Upstream base

Development currently depends (by path, locally) on the `lance` workspace at
`/home/gavin/data/kv-storage/lance-format/lance`, branch `feat/reader-batch-ranges`,
worktree HEAD `d5ed96e3c` (contains PR-1 `b1c1f6087` and PR-2 `96ea43dd4`).

## License

Apache-2.0. See [LICENSE](LICENSE).

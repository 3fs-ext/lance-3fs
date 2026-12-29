# Aliyun 5-node 25G eRDMA + 3FS benchmark suite

This directory prepares the repeatable **single-rental** cloud benchmark for
`lance-3fs` (M4): one 5-node Aliyun ECS Spot cluster (client + 3 storage + meta,
same VPC/AZ, eRDMA Standard 25G target), one command to run the full comparison
matrix, and an automatic destroy path so a run never leaves rented instances
behind.

## Files

| File | Purpose |
| :--- | :--- |
| `scripts/bench_3fs_cluster.sh` | Lifecycle orchestrator: `plan`, `preflight`, `provision`, `bootstrap`, `datasets`, `run`, `report`, `status`, `destroy`, `all` |
| `scripts/bench_3fs_run.py` | SSH matrix driver and report writer (`raw.jsonl`, `summary.md`, `manifest.json`) |
| `scripts/bench_pytorch_dataloader.py` | Optional client-side PyTorch `StatefulDataLoader` / `DataLoader` spawn benchmark |
| `scripts/bench_3fs_cluster.env.example` | Documented configuration template |
| `scripts/test_bench_3fs_cluster.sh` | Local syntax/dry-run/mock smoke tests (no cloud calls) |

## Cost / lifecycle guard

- `MAX_CLUSTER_MINUTES=120` by default (1–2 hour target).
- In `CLUSTER_MODE=create`, `provision` records instance/disk IDs in
  `bench-results/bench_3fs_cluster/<run-id>/state.env` **incrementally** and starts
  an independent `nohup` watchdog. If the local shell is killed or the deadline
  expires, the watchdog invokes `destroy` for only this run's IDs.
- `all` installs an `EXIT / INT / TERM / HUP` trap:
  - successful exit destroys the cluster unless `--keep` / `KEEP_CLUSTER=1`;
  - failed exit destroys the cluster unless `KEEP_ON_FAILURE=1`;
  - `provision` alone keeps a successfully created cluster for manual follow-up,
    but destroys it if provisioning fails midway.
- `destroy` uses the saved `INSTANCE_IDS` / `DISK_IDS` (never a broad tag/list
  delete) and is idempotent.
- `CLUSTER_MODE=attach` never creates or destroys cloud resources.
- Page-cache drops and per-run timeouts (`BENCH_TIMEOUT_SECONDS=600`) are
  enforced inside the matrix driver; the matrix also aborts when the deadline
  epoch is reached.

## Topology (fixed layout expected by the offline bundle)

| Role | Private IP | Notes |
| :--- | :--- | :--- |
| client | `10.0.1.5` | Public IP for SSH only; FUSE + benchmark process; `/data` results disk |
| storage1–3 | `10.0.1.1–3` | 3 × 500 GiB ESSD AutoPL (30,000 IOPS) data disk; 3FS storage |
| meta | `10.0.1.4` | 500 GiB data disk; FoundationDB + mgmtd + meta |

All five nodes are in the same region/AZ/VPC/vSwitch, with eRDMA enabled and
`compat_mode=1` (see `review/lance_3fs_erdma_aliyun_cluster_deployment.md` for
the driver/3FS patch details). Storage/meta are reached through `ProxyJump` on
the client.

## Local validation (no cloud cost)

```bash
cd lance-3fs
bash scripts/test_bench_3fs_cluster.sh

# Print the plan only:
scripts/bench_3fs_cluster.sh --config scripts/bench_3fs_cluster.env.example plan

# Print every SSH/cloud/driver command without executing anything:
scripts/bench_3fs_cluster.sh --config scripts/bench_3fs_cluster.env.example \
  --dry-run --run-id dryrun-001 all

# Generate a deterministic mock report to validate summary aggregation:
python3 scripts/bench_3fs_run.py --mock --run-id mock-001 \
  --out-dir /tmp/lance_3fs_mock_results --reps 2 --backends fuse,threefs_prod
```

## Real run

1. Copy the example config outside version control or to
   `scripts/bench_3fs_cluster.env` (ignored by `.gitignore`; never commit
   credentials or private keys):

   ```bash
   cp scripts/bench_3fs_cluster.env.example scripts/bench_3fs_cluster.env
   # edit SSH_KEY, CLIENT_PUBLIC_IP / private IPs (attach), or Aliyun IDs (create)
   ```

2. **Attach to an existing 5-node 3FS cluster** (reuse the previous cloud
   cluster/offline bundle without renting):

   ```bash
   scripts/bench_3fs_cluster.sh --config scripts/bench_3fs_cluster.env all
   ```

   Set `ASSUME_3FS_READY=1` if 3FS/FUSE/USRBIO are already running. The script
   uploads `lance-3fs-bench` (prebuilt locally by `prebuild_local`) and scripts,
   verifies `probe --require-3fs --path /mnt/3fs`, creates/reuses datasets, runs
   the matrix, and leaves the existing cluster untouched.

3. **Rent a fresh 5-node Spot cluster and destroy it at the end**:

   ```bash
   CLUSTER_MODE=create \
   ALIYUN_REGION=cn-hangzhou ALIYUN_ZONE=cn-hangzhou-h \
   VSWITCH_ID=vsw-xxx SECURITY_GROUP_ID=sg-xxx \
   IMAGE_ID=ubuntu_22_04_x64_20G_alibase_xxx KEY_PAIR_NAME=your-key \
   SSH_KEY=/path/to/your-key.pem \
   RESTORE_3FS_BUNDLE=1 OFFLINE_BUNDLE_DIR=../3fs_offline_bundle \
   scripts/bench_3fs_cluster.sh --run-id m4-$(date +%Y%m%d-%H%M%S) all
   ```

   - `prebuild_local` compiles `lance-3fs-bench` **before** `provision`, so compile
     time is not billed.
   - `RunInstances` creates 5 PostPaid instances (`SpotStrategy=SpotAsPriceGo` by
     default) with names `lance-3fs-<run-id>-<role>` and attaches data disks
     (`PROVISION_DATA_DISKS=1`; verify `DATA_DISK_DEVICE`/`DATA_DISK_EXTRA_ARGS`
     for your image/account).
   - `RESTORE_3FS_BUNDLE=1` uploads/restores `../3fs_offline_bundle` (prebuilt
     3FS + eRDMA + configs); fresh FoundationDB/cluster initialization and token
     creation still require your site-specific `BOOTSTRAP_HOOK=...` (see the
     deployment document). `FORMAT_DATA_DISKS=1` is destructive and is off by
     default; set it only for brand-new disposable disks.
   - On success or failure the EXIT trap/watchdog destroys only this run's
     instances and disks; artifacts remain in
     `bench-results/bench_3fs_cluster/<run-id>/`.

   Subcommands can also be run separately: `preflight`, `provision`, `bootstrap`,
   `datasets`, `run`, `report`, `status`, `destroy`.

## Matrix and outputs

`bench_3fs_run.py` writes under `<artifact_dir>/<run-id>/`:

- `raw.jsonl`: one row per case/backend/rep with status, command, elapsed ms,
  throughput MiB/s, latency us/row, client CPU ms (bash `time` user+sys),
  read bytes/IOPS, alloc/prep failures when exposed, and stdout/stderr tails on
  error;
- `summary.md`: medians per case/backend, successful/error/skipped counts;
- `manifest.json`: topology/config/artifact metadata;
- `runtime_meta.json`: `/dev/shm` used KB before/after (residual check);
- `fingerprint-{client,storage1,storage2,storage3,meta}.txt`: host/kernel/eRDMA/
  disk/FUSE/service evidence;
- `dry_run_plan.json` when invoked with `--dry-run`;
- optional `pytorch_bench.jsonl` (when `PYTHON_BENCH=1`).

Cases: `wide_big_vec_scan` (~2 GiB), `blob_big_payload_scan` (~1 GiB),
`wide_big_take_1024`, `wide_big_take_4096`; defaults: 3 reps, 32 shards,
64 MiB iov/shard, 2048 ior entries, batch 64 ranges / 16 MiB.

Backends (`BENCH_BACKENDS`):

- `fuse`: POSIX/FUSE baseline;
- `threefs_prod`: production `lance-3fs-bench --uri threefs:///mnt/3fs/...`;
- `usrbio_pr2`, `usrbio_pr1`, `usrbio_baseline`: archived `3fs_bench` JSON
  harness (requires `LEGACY_BENCH_BIN`, also used to create datasets if they do
  not exist).

### Driver notes / M4 follow-ups

- `lance-3fs-bench` exposes `probe` and `bench` with `--mode all|scan|take`
  (separate scan/take timing), `--project`, `--seed`, `--no-zero-copy`,
  `--strict-batch`, and the pool/batch knobs `--shards`, `--iov-mb`,
  `--entries`, `--batch-ranges`, `--batch-bytes-mb` (all passed through by
  `bench_3fs_run.py`). `bench` prints `[BENCH] scan` / `[BENCH] take` /
  `[BENCH] io` lines which the matrix driver parses per case; alloc/prep/
  lazy-shard counters are still not exposed and `alloc/prep failures` is
  recorded only when the output provides them (`-` otherwise).
- The archived `3fs_bench` harness is useful for dataset writing and FUSE /
  USRBIO PR1/PR2 comparison, but its USRBIO provider does an iov → `Bytes`
  copy; use `threefs_prod` for the production zero-copy claim.
- The FUSE baseline can run through `legacy` (`LEGACY_BENCH_BIN` set) or through
  the production CLI's `file://` URI when no legacy binary is configured.

## PyTorch StatefulDataLoader (optional)

`PYTHON_BENCH=1` invokes `scripts/bench_pytorch_dataloader.py` on the client.
It requires `torch` (and optionally `torchdata` for `StatefulDataLoader`) plus
lockstep `lance` + `lance_3fs` wheels installed in the client Python
environment; see the repository `README.md` for the lockstep build. The script
uses `ThreeFsBatchDataset` with `multiprocessing_context="spawn"` and writes
`pytorch_bench.jsonl` with rows/s, batches/s and client CPU ms per epoch.

## Security

- Keep Aliyun credentials in `aliyun configure`/environment, not in config files
  committed to git.
- `SSH_KEY` is read locally; no private key is passed to an external service.
- Storage/meta have no public IP; SSH uses `ProxyJump` through the client.
- `destroy` only acts on IDs written by this run's `provision` state.

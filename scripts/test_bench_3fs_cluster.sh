#!/usr/bin/env bash
# Local, zero-cloud-cost smoke tests for the M4 Aliyun 5-node benchmark suite.
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

bash -n "$SCRIPT_DIR/bench_3fs_cluster.sh"
python3 -m py_compile "$SCRIPT_DIR/bench_3fs_run.py" "$SCRIPT_DIR/bench_pytorch_dataloader.py"

help_out="$("$SCRIPT_DIR/bench_3fs_cluster.sh" --help)"
grep -q 'Commands:' <<< "$help_out"
plan_out="$("$SCRIPT_DIR/bench_3fs_cluster.sh" --config "$SCRIPT_DIR/bench_3fs_cluster.env.example" plan)"
grep -q 'storage3' <<< "$plan_out"
"$SCRIPT_DIR/bench_3fs_cluster.sh" --config "$SCRIPT_DIR/bench_3fs_cluster.env.example" \
  --dry-run --run-id dryrun-suite plan >/dev/null

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

ARTIFACT_DIR="$tmpdir/artifacts" \
  "$SCRIPT_DIR/bench_3fs_cluster.sh" --config "$SCRIPT_DIR/bench_3fs_cluster.env.example" \
  --dry-run --run-id dryrun-all all >/dev/null
test -f "$tmpdir/artifacts/dryrun-all/dry_run_plan.json"
grep -q 'wide_big_vec_scan' "$tmpdir/artifacts/dryrun-all/dry_run_plan.json"

python3 "$SCRIPT_DIR/bench_3fs_run.py" --mock --run-id mock-suite \
  --out-dir "$tmpdir/mock" --reps 2 --backends fuse,threefs_prod >/dev/null
test -s "$tmpdir/mock/raw.jsonl"
grep -q 'wide_big_take_4096' "$tmpdir/mock/summary.md"
grep -q 'successful rows:' "$tmpdir/mock/summary.md"

echo "bench_3fs_cluster local smoke tests OK"

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
#
# One-command Aliyun 5-node (25G eRDMA + 3FS) benchmark lifecycle for lance-3fs.
# See scripts/README.md and scripts/bench_3fs_cluster.env.example.
set -Eeuo pipefail
IFS=$'\n\t'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DEFAULT_CONFIG="$SCRIPT_DIR/bench_3fs_cluster.env"
CONFIG_FILE="${BENCH_CONFIG:-$DEFAULT_CONFIG}"

COMMAND=""
DRY_RUN=0
CLI_KEEP=0
CLI_MAX_MINUTES=""
CLI_REPS=""
CLI_RUN_ID=""
SKIP_PROVISION=0
SKIP_BOOTSTRAP=0
SKIP_DATASETS=0
SKIP_RUN=0
SKIP_DESTROY=0

INSTANCE_IDS=()
DISK_IDS=()
CREATED=0
DESTROYED=0
DEADLINE_EPOCH=""
RUN_START_EPOCH=""
WATCHDOG_PID=""

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

usage() {
    cat <<'USAGE'
Usage: scripts/bench_3fs_cluster.sh [options] <command>

Commands:
  plan       Print the 5-node topology, cost guard and benchmark matrix
  preflight  Validate config/tools and check SSH/RDMA/3FS readiness
  provision  Create the 5-node spot cluster and data disks (CLUSTER_MODE=create)
  bootstrap  Upload binaries/scripts, optionally restore 3FS offline bundle, verify
  datasets   Create or reuse wide_big_ds and blob_big_ds on the 3FS FUSE mount
  run        Execute the benchmark matrix and write raw.jsonl + summary.md
  report     Print artifact paths and summary location
  status     Show run state, deadline and remaining budget
  destroy    Destroy only instances/disks created by this run
  all        prebuild -> preflight -> provision -> bootstrap -> datasets -> run
             (in create mode a trap destroys the cluster on exit unless --keep)

Options:
  --config FILE       Config file (default: scripts/bench_3fs_cluster.env)
  --run-id ID         Override run id
  --dry-run           Print every remote/cloud command without executing it
  --keep              Keep the cluster after a successful run
  --skip-destroy      Alias for --keep
  --max-minutes N     Hard cluster wall-clock budget (default 120)
  --reps N            Benchmark repetitions per case/backend
  --skip-provision    Skip provision (use with attach or an existing state)
  --skip-bootstrap    Skip bootstrap
  --skip-datasets     Skip dataset creation/check
  --skip-run          Skip benchmark matrix
  -h, --help          Show this help

Environment overrides take precedence over the config file. Never commit
Aliyun credentials or private keys.
USAGE
}

# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------
load_config_file() {
    local file="$1"
    [[ -f "$file" ]] || return 0
    local line key val
    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line%$'\r'}"
        [[ "$line" =~ ^[[:space:]]*$ ]] && continue
        [[ "$line" =~ ^[[:space:]]*# ]] && continue
        [[ "$line" == *=* ]] || die "invalid config line (expected KEY=VALUE): $line"
        key="${line%%=*}"
        val="${line#*=}"
        key="$(printf '%s' "$key" | tr -d '[:space:]')"
        [[ "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || die "invalid config key: $key"
        if [[ "$val" =~ ^\"(.*)\"$ ]]; then
            val="${BASH_REMATCH[1]}"
        elif [[ "$val" =~ ^\'(.*)\'$ ]]; then
            val="${BASH_REMATCH[1]}"
        else
            # Strip unquoted trailing comments after whitespace.
            val="${val%%[[:space:]]#*}"
            val="${val%"${val##*[![:space:]]}"}"
        fi
        if [[ -z "${!key+x}" ]]; then
            printf -v "$key" '%s' "$val"
            export "$key"
        fi
    done < "$file"
}

# Pre-scan --config so config file is loaded before defaults/other options.
_seen_config=0
_prev=""
for _arg in "$@"; do
    if [[ $_seen_config == 1 ]]; then
        CONFIG_FILE="$_arg"
        _seen_config=0
        continue
    fi
    if [[ "$_arg" == "--config" ]]; then
        _seen_config=1
        continue
    fi
    if [[ "$_arg" == --config=* ]]; then
        CONFIG_FILE="${_arg#--config=}"
        continue
    fi
    _prev="$_arg"
done
: "$_prev"
if [[ $_seen_config == 1 ]]; then
    die "--config requires a file argument"
fi

if [[ -f "$CONFIG_FILE" ]]; then
    load_config_file "$CONFIG_FILE"
fi

# Defaults (environment/config values win).
: "${CLUSTER_MODE:=attach}"
: "${ARTIFACT_DIR:=$ROOT_DIR/bench-results/bench_3fs_cluster}"
: "${ALIYUN_CLI:=aliyun}"
: "${ALIYUN_REGION:=cn-hangzhou}"
: "${ALIYUN_ZONE:=cn-hangzhou-h}"
: "${ALIYUN_PROFILE:=}"
: "${INSTANCE_TYPE:=ecs.c9i.4xlarge}"
: "${INSTANCE_CHARGE_TYPE:=PostPaid}"
: "${SPOT_STRATEGY:=SpotAsPriceGo}"
: "${SPOT_DURATION_HOURS:=0}"
: "${USE_FIXED_PRIVATE_IPS:=1}"
: "${CLIENT_PUBLIC_BANDWIDTH_MBPS:=100}"
: "${PROVISION_EXTRA_ARGS:=}"
: "${PROVISION_DATA_DISKS:=1}"
: "${DATA_DISK_CATEGORY:=cloud_auto}"
: "${STORAGE_DATA_DISK_SIZE_GB:=500}"
: "${META_DATA_DISK_SIZE_GB:=500}"
: "${CLIENT_DATA_DISK_SIZE_GB:=200}"
: "${DATA_DISK_IOPS:=30000}"
: "${DATA_DISK_DEVICE:=/dev/xvdb}"
: "${DATA_DISK_EXTRA_ARGS:=}"
: "${FORMAT_DATA_DISKS:=0}"
: "${MAX_CLUSTER_MINUTES:=120}"
: "${WATCHDOG:=1}"
: "${DESTROY_ON_EXIT:=1}"
: "${KEEP_CLUSTER:=0}"
: "${KEEP_ON_FAILURE:=0}"
: "${CLIENT_PRIVATE_IP:=10.0.1.5}"
: "${STORAGE_PRIVATE_IPS:=10.0.1.1,10.0.1.2,10.0.1.3}"
: "${META_PRIVATE_IP:=10.0.1.4}"
: "${SSH_USER:=root}"
: "${SSH_KEY:=}"
: "${CLIENT_SSH_HOST:=}"
: "${REMOTE_WORK_DIR:=/data/bench}"
: "${REMOTE_RESULTS_DIR:=/data/results}"
: "${REMOTE_3FS_MOUNT:=/mnt/3fs}"
: "${REMOTE_DATASET_ROOT:=/mnt/3fs/bench}"
: "${REMOTE_LIB_PATH:=/opt/3fs/lib/libhf3fs_api_shared.so}"
: "${ASSUME_3FS_READY:=0}"
: "${SKIP_BOOTSTRAP:=0}"
: "${RESTORE_3FS_BUNDLE:=0}"
: "${OFFLINE_BUNDLE_DIR:=../3fs_offline_bundle}"
: "${UPLOAD_3FS_SOURCE:=0}"
: "${INSTALL_APT_DEPS:=0}"
: "${BOOTSTRAP_HOOK:=}"
: "${SKIP_SYSTEM_TUNING:=0}"
: "${BUILD_MODE:=local}"
: "${BENCH_BIN_LOCAL:=}"
: "${LEGACY_BENCH_BIN:=}"
: "${UPLOAD_LEGACY_BENCH:=1}"
: "${SKIP_DATASETS:=0}"
: "${WIDE_DATASET:=wide_big_ds}"
: "${BLOB_DATASET:=blob_big_ds}"
: "${WIDE_BIG_ROWS:=524288}"
: "${WIDE_BIG_VEC_DIM:=1024}"
: "${WIDE_BIG_PAYLOAD_BYTES:=4096}"
: "${WIDE_BIG_FILES:=32}"
: "${WIDE_BIG_PAGE_MB:=32}"
: "${BLOB_BIG_ROWS:=32}"
: "${BLOB_BIG_BLOB_MB:=32}"
: "${BLOB_BIG_FILES:=32}"
: "${BLOB_BIG_PAGE_MB:=32}"
: "${DATASET_CREATE_CMD:=}"
: "${BENCH_BACKENDS:=fuse,threefs_prod,usrbio_pr2}"
: "${BENCH_REPS:=3}"
: "${BENCH_TIMEOUT_SECONDS:=600}"
: "${DROP_CACHES:=1}"
: "${BENCH_TAKE_COUNTS:=1024,4096}"
: "${BENCH_SHARDS:=32}"
: "${BENCH_IOV_MB:=64}"
: "${BENCH_ENTRIES:=2048}"
: "${BENCH_BATCH_RANGES:=64}"
: "${BENCH_BATCH_BYTES_MB:=16}"
: "${PYTHON_BENCH:=0}"
: "${PYTHON_BENCH_EPOCHS:=3}"
: "${PYTHON_BENCH_BATCH_SIZE:=128}"
: "${PYTHON_BENCH_WORKERS:=2}"
: "${VSWITCH_ID:=}"
: "${SECURITY_GROUP_ID:=}"
: "${IMAGE_ID:=}"
: "${KEY_PAIR_NAME:=}"
: "${RUN_ID:=run-$(date -u +%Y%m%d-%H%M%S)}"

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------
while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --config)
            [[ $# -ge 2 ]] || die "--config requires a file argument"
            CONFIG_FILE="$2"; shift 2 ;;
        --config=*) CONFIG_FILE="${1#--config=}"; shift ;;
        --dry-run) DRY_RUN=1; shift ;;
        --keep|--skip-destroy) CLI_KEEP=1; shift ;;
        --run-id)
            [[ $# -ge 2 ]] || die "--run-id requires a value"
            CLI_RUN_ID="$2"; shift 2 ;;
        --run-id=*) CLI_RUN_ID="${1#--run-id=}"; shift ;;
        --max-minutes)
            [[ $# -ge 2 ]] || die "--max-minutes requires a value"
            CLI_MAX_MINUTES="$2"; shift 2 ;;
        --max-minutes=*) CLI_MAX_MINUTES="${1#--max-minutes=}"; shift ;;
        --reps)
            [[ $# -ge 2 ]] || die "--reps requires a value"
            CLI_REPS="$2"; shift 2 ;;
        --reps=*) CLI_REPS="${1#--reps=}"; shift ;;
        --skip-provision) SKIP_PROVISION=1; shift ;;
        --skip-bootstrap) SKIP_BOOTSTRAP=1; shift ;;
        --skip-datasets) SKIP_DATASETS=1; shift ;;
        --skip-run) SKIP_RUN=1; shift ;;
        -*) die "unknown option: $1 (try --help)" ;;
        *)
            [[ -z "$COMMAND" ]] || die "unexpected extra command: $1"
            COMMAND="$1"; shift ;;
    esac
done

[[ -n "$COMMAND" ]] || { usage >&2; exit 2; }
[[ -n "$CLI_RUN_ID" ]] && RUN_ID="$CLI_RUN_ID"
[[ -n "$CLI_MAX_MINUTES" ]] && MAX_CLUSTER_MINUTES="$CLI_MAX_MINUTES"
[[ -n "$CLI_REPS" ]] && BENCH_REPS="$CLI_REPS"
if [[ $CLI_KEEP == 1 ]]; then
    KEEP_CLUSTER=1
    DESTROY_ON_EXIT=0
fi
if [[ "$KEEP_CLUSTER" == "1" ]]; then
    DESTROY_ON_EXIT=0
fi
RUN_ID="${RUN_ID//[^A-Za-z0-9._-]/-}"
CLIENT_SSH_HOST="${CLIENT_SSH_HOST:-${CLIENT_PUBLIC_IP:-}}"
RUN_DIR="$ARTIFACT_DIR/$RUN_ID"
STATE_FILE="$RUN_DIR/state.env"
WATCHDOG_PID_FILE="$RUN_DIR/watchdog.pid"
WATCHDOG_LOG="$RUN_DIR/watchdog.log"
RUN_START_EPOCH="$(date +%s)"
if [[ -z "$DEADLINE_EPOCH" || "$DEADLINE_EPOCH" == "0" ]]; then
    DEADLINE_EPOCH=$((RUN_START_EPOCH + MAX_CLUSTER_MINUTES * 60))
fi

validate_number() {
    local name="$1" value="$2" min="$3" max="$4"
    [[ "$value" =~ ^[0-9]+$ ]] || die "$name must be an integer: $value"
    (( value >= min && value <= max )) || die "$name must be in [$min, $max], got $value"
}

validate_common() {
    validate_number MAX_CLUSTER_MINUTES "$MAX_CLUSTER_MINUTES" 1 240
    validate_number BENCH_REPS "$BENCH_REPS" 1 50
    validate_number BENCH_TIMEOUT_SECONDS "$BENCH_TIMEOUT_SECONDS" 10 7200
    [[ "$CLUSTER_MODE" == "attach" || "$CLUSTER_MODE" == "create" ]] || die "CLUSTER_MODE must be attach or create"
    [[ "$SSH_USER" =~ ^[A-Za-z0-9._-]+$ ]] || die "invalid SSH_USER: $SSH_USER"
    if (( MAX_CLUSTER_MINUTES > 180 )); then
        log "WARN: MAX_CLUSTER_MINUTES=$MAX_CLUSTER_MINUTES exceeds the 1-2h cost guard target"
    fi
}

require_cmd() {
    command -v "$1" >/dev/null 2>&1 || die "missing required local tool: $1"
}

ensure_run_dir() {
    mkdir -p "$RUN_DIR"
}

state_write() {
    ensure_run_dir
    local tmp="$STATE_FILE.tmp"
    {
        printf 'RUN_ID=%s\n' "$RUN_ID"
        printf 'CLUSTER_MODE=%s\n' "$CLUSTER_MODE"
        printf 'CREATED=%s\n' "$CREATED"
        printf 'DESTROYED=%s\n' "$DESTROYED"
        printf 'INSTANCE_IDS=%s\n' "$(IFS=,; echo "${INSTANCE_IDS[*]:-}")"
        printf 'DISK_IDS=%s\n' "$(IFS=,; echo "${DISK_IDS[*]:-}")"
        printf 'CLIENT_PUBLIC_IP=%s\n' "${CLIENT_PUBLIC_IP:-}"
        printf 'CLIENT_PRIVATE_IP=%s\n' "${CLIENT_PRIVATE_IP:-}"
        printf 'STORAGE_PRIVATE_IPS=%s\n' "${STORAGE_PRIVATE_IPS:-}"
        printf 'META_PRIVATE_IP=%s\n' "${META_PRIVATE_IP:-}"
        printf 'DEADLINE_EPOCH=%s\n' "$DEADLINE_EPOCH"
        printf 'RUN_START_EPOCH=%s\n' "$RUN_START_EPOCH"
        printf 'ALIYUN_REGION=%s\n' "${ALIYUN_REGION:-}"
        printf 'ALIYUN_PROFILE=%s\n' "${ALIYUN_PROFILE:-}"
    } > "$tmp"
    mv "$tmp" "$STATE_FILE"
}

declare -A STATE=()
state_load() {
    [[ -f "$STATE_FILE" ]] || return 1
    local key val
    STATE=()
    while IFS='=' read -r key val || [[ -n "$key" ]]; do
        [[ -n "$key" ]] || continue
        STATE["$key"]="$val"
    done < "$STATE_FILE"
    return 0
}

deadline_check() {
    local now remaining
    now="$(date +%s)"
    remaining=$((DEADLINE_EPOCH - now))
    if (( remaining <= 0 )); then
        die "cluster wall-clock budget exhausted (MAX_CLUSTER_MINUTES=$MAX_CLUSTER_MINUTES, deadline=$DEADLINE_EPOCH)"
    fi
    log "cluster budget remaining: $((remaining / 60))m $((remaining % 60))s"
}

# ---------------------------------------------------------------------------
# SSH / SCP helpers
# ---------------------------------------------------------------------------
require_ssh_config() {
    [[ -n "$CLIENT_SSH_HOST" ]] || die "CLIENT_PUBLIC_IP (or CLIENT_SSH_HOST) is required"
    [[ -n "$SSH_KEY" ]] || die "SSH_KEY is required"
    [[ -f "$SSH_KEY" ]] || die "SSH_KEY not found: $SSH_KEY"
}

ssh_client() {
    local remote_cmd="$1"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] ssh client: $remote_cmd"
        return 0
    fi
    require_ssh_config
    ssh -i "$SSH_KEY" \
        -o BatchMode=yes -o StrictHostKeyChecking=no \
        -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 \
        -o ServerAliveInterval=30 \
        "${SSH_USER}@${CLIENT_SSH_HOST}" "$remote_cmd"
}

ssh_node() {
    local host="$1" remote_cmd="$2"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] ssh ${host}: $remote_cmd"
        return 0
    fi
    require_ssh_config
    ssh -i "$SSH_KEY" \
        -o BatchMode=yes -o StrictHostKeyChecking=no \
        -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 \
        -o ServerAliveInterval=30 \
        -o "ProxyCommand=ssh -i '${SSH_KEY}' -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 -W %h:%p ${SSH_USER}@${CLIENT_SSH_HOST}" \
        "${SSH_USER}@${host}" "$remote_cmd"
}

scp_to_client() {
    local local_path="$1" remote_path="$2"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] scp $local_path -> client:$remote_path"
        return 0
    fi
    require_ssh_config
    scp -i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=no \
        -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 \
        -q "$local_path" "${SSH_USER}@${CLIENT_SSH_HOST}:${remote_path}"
}

scp_to_node() {
    local host="$1" local_path="$2" remote_path="$3"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] scp $local_path -> ${host}:${remote_path}"
        return 0
    fi
    require_ssh_config
    scp -i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=no \
        -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 \
        -o "ProxyCommand=ssh -i '${SSH_KEY}' -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20 -W %h:%p ${SSH_USER}@${CLIENT_SSH_HOST}" \
        -q "$local_path" "${SSH_USER}@${host}:${remote_path}"
}

# ---------------------------------------------------------------------------
# Aliyun ECS helpers
# ---------------------------------------------------------------------------
run_aliyun() {
    local -a cmd=("$ALIYUN_CLI")
    if [[ -n "$ALIYUN_PROFILE" ]]; then
        cmd+=(--profile "$ALIYUN_PROFILE")
    fi
    cmd+=(ecs "$@")
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] ${cmd[*]}"
        return 0
    fi
    "${cmd[@]}"
}

_aliyun_global() {
    local -a cmd=("$ALIYUN_CLI")
    if [[ -n "$ALIYUN_PROFILE" ]]; then
        cmd+=(--profile "$ALIYUN_PROFILE")
    fi
    cmd+=("$@")
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] ${cmd[*]}"
        return 0
    fi
    "${cmd[@]}"
}

storage_ip_list() {
    local -a out=()
    IFS=',' read -r -a out <<< "$STORAGE_PRIVATE_IPS"
    local ip
    for ip in "${out[@]}"; do
        [[ -n "$ip" ]] && printf '%s\n' "$ip"
    done
}

client_private_ip() { printf '%s' "${CLIENT_PRIVATE_IP:-}"; }

# ---------------------------------------------------------------------------
# Plan / status / report
# ---------------------------------------------------------------------------
print_plan() {
    local -a storage_ips=()
    mapfile -t storage_ips < <(storage_ip_list)
    local case_count=2
    IFS=',' read -r -a take_counts <<< "$BENCH_TAKE_COUNTS"
    case_count=$((case_count + ${#take_counts[@]}))
    IFS=',' read -r -a backends <<< "$BENCH_BACKENDS"
    local runs=$((case_count * ${#backends[@]} * BENCH_REPS))
    cat <<EOF
== lance-3fs Aliyun 5-node benchmark plan ==
run_id:              $RUN_ID
mode:                $CLUSTER_MODE
artifact_dir:        $RUN_DIR
max_cluster_minutes: $MAX_CLUSTER_MINUTES (hard watchdog + phase deadline checks)
destroy_on_exit:     $DESTROY_ON_EXIT
instance_type:       $INSTANCE_TYPE (eRDMA standard, 25G target)
region/zone:         $ALIYUN_REGION / $ALIYUN_ZONE

Topology (5 nodes, same VPC/vSwitch/AZ):
  client   private=${CLIENT_PRIVATE_IP:-<assigned>} public=${CLIENT_PUBLIC_IP:-<assigned/configured>}  FUSE + benchmark orchestrator
EOF
    local i=1
    for ip in "${storage_ips[@]}"; do
        printf '  storage%d private=%s 3FS storage + data disk\n' "$i" "$ip"
        i=$((i + 1))
    done
    cat <<EOF
  meta     private=${META_PRIVATE_IP:-<assigned>} 3FS mgmtd + meta + FoundationDB

Benchmark matrix:
  datasets: $REMOTE_DATASET_ROOT/$WIDE_DATASET (~2 GiB wide vec), $REMOTE_DATASET_ROOT/$BLOB_DATASET (~1 GiB blob)
  backends: $BENCH_BACKENDS
  cases:    wide_big_vec_scan, blob_big_payload_scan, wide_big_take_{$BENCH_TAKE_COUNTS}
  reps:     $BENCH_REPS (separate process + page-cache drop before each run)
  usrbio:   shards=$BENCH_SHARDS iov_mb=$BENCH_IOV_MB entries=$BENCH_ENTRIES batch_ranges=$BENCH_BATCH_RANGES batch_bytes_mb=$BENCH_BATCH_BYTES_MB
  total planned benchmark runs: ~$runs
  artifacts: $RUN_DIR/{raw.jsonl,summary.md,manifest.json,fingerprint-*.txt}

Lifecycle:
EOF
    if [[ "$CLUSTER_MODE" == "create" ]]; then
        cat <<EOF
  1. prebuild: $BENCH_BIN_LOCAL or cargo build --release -p lance-3fs-cli (before renting)
  2. provision: 5x $INSTANCE_TYPE $INSTANCE_CHARGE_TYPE/$SPOT_STRATEGY + data disks, tagged by run_id
  3. watchdog: auto-destroy at $MAX_CLUSTER_MINUTES min if shell is killed
  4. bootstrap: upload binaries/scripts, optional offline 3FS bundle restore, fingerprint + probe
  5. datasets: create wide_big_ds / blob_big_ds if missing
  6. run: matrix via scripts/bench_3fs_run.py
  7. destroy: DeleteInstance/DeleteDisk for only this run's IDs in EXIT/INT/TERM trap
EOF
    else
        cat <<EOF
  1. preflight: SSH to 5 nodes, check eRDMA, FUSE /mnt/3fs, /dev/shm, USRBIO probe
  2. bootstrap: upload binaries/scripts, fingerprint (no ECS lifecycle in attach mode)
  3. datasets: create/reuse wide_big_ds / blob_big_ds
  4. run: matrix via scripts/bench_3fs_run.py; no cloud resources are destroyed
EOF
    fi
}

print_status() {
    if state_load; then
        local now remaining
        now="$(date +%s)"
        remaining=$(( ${STATE[DEADLINE_EPOCH]:-0} - now ))
        cat <<EOF
run_id:        ${STATE[RUN_ID]:-}
mode:          ${STATE[CLUSTER_MODE]:-}
created:       ${STATE[CREATED]:-}
destroyed:     ${STATE[DESTROYED]:-}
client_public: ${STATE[CLIENT_PUBLIC_IP]:-}
storage:       ${STATE[STORAGE_PRIVATE_IPS]:-}
meta:          ${STATE[META_PRIVATE_IP]:-}
instances:     ${STATE[INSTANCE_IDS]:-}
disks:         ${STATE[DISK_IDS]:-}
deadline:      ${STATE[DEADLINE_EPOCH]:-} (remaining=${remaining}s)
state_file:    $STATE_FILE
EOF
    else
        log "no state file at $STATE_FILE"
    fi
}

# ---------------------------------------------------------------------------
# Preflight
# ---------------------------------------------------------------------------
preflight_cluster() {
    validate_common
    log "preflight: mode=$CLUSTER_MODE run_id=$RUN_ID"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] preflight would validate SSH/RDMA/3FS on 5 nodes and config"
        return 0
    fi
    require_cmd ssh
    require_cmd scp
    require_cmd python3
    require_cmd jq
    require_ssh_config

    if [[ "$CLUSTER_MODE" == "create" ]]; then
        require_cmd "$ALIYUN_CLI"
        [[ -n "$VSWITCH_ID" && -n "$SECURITY_GROUP_ID" && -n "$IMAGE_ID" && -n "$KEY_PAIR_NAME" ]] \
            || die "create mode requires VSWITCH_ID, SECURITY_GROUP_ID, IMAGE_ID, KEY_PAIR_NAME"
        _aliyun_global sts GetCallerIdentity >/dev/null || die "Aliyun CLI credentials check failed"
        if [[ -f "$STATE_FILE" ]]; then
            die "state already exists for run_id=$RUN_ID ($STATE_FILE); use a new --run-id or destroy first"
        fi
        log "preflight: Aliyun credentials and provisioning config OK"
    else
        [[ -n "$CLIENT_PUBLIC_IP" || -n "$CLIENT_SSH_HOST" ]] || die "attach mode requires CLIENT_PUBLIC_IP/CLIENT_SSH_HOST"
        ssh_client "hostname; nproc; free -m; uname -r" >/dev/null \
            || die "cannot SSH to client $CLIENT_SSH_HOST"
        local ip
        while IFS= read -r ip; do
            [[ -n "$ip" ]] || continue
            ssh_node "$ip" "true" || die "cannot SSH to storage node $ip via client"
        done < <(storage_ip_list)
        [[ -n "$META_PRIVATE_IP" ]] || die "attach mode requires META_PRIVATE_IP"
        ssh_node "$META_PRIVATE_IP" "true" || die "cannot SSH to meta $META_PRIVATE_IP via client"
    fi

    # Lightweight 5-node readiness checks (non-fatal for optional tools).
    ssh_client "set -e; mountpoint -q '$REMOTE_3FS_MOUNT'; df -Pk /dev/shm | tail -1; ibv_devinfo 2>/dev/null | grep -E 'hca_id|port:' | head -5; rdma link show 2>/dev/null | head -5; cat /sys/module/erdma/parameters/compat_mode 2>/dev/null || true" >/dev/null \
        || die "client readiness check failed (need mounted $REMOTE_3FS_MOUNT, /dev/shm, eRDMA)"
    log "preflight: 5-node SSH and basic RDMA/3FS checks passed"
}

# ---------------------------------------------------------------------------
# Local build
# ---------------------------------------------------------------------------
prebuild_local() {
    [[ "$BUILD_MODE" == "local" ]] || { log "build mode=$BUILD_MODE; skipping local prebuild"; return 0; }
    if [[ -z "$BENCH_BIN_LOCAL" ]]; then
        BENCH_BIN_LOCAL="$ROOT_DIR/target/release/lance-3fs-bench"
    fi
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] ensure local binary: $BENCH_BIN_LOCAL (cargo build --release -p lance-3fs-cli if missing)"
        return 0
    fi
    if [[ ! -x "$BENCH_BIN_LOCAL" ]]; then
        require_cmd cargo
        log "prebuild: compiling release lance-3fs-bench (may take minutes; done before rental)"
        (cd "$ROOT_DIR" && cargo build --release -p lance-3fs-cli -q)
    fi
    [[ -x "$BENCH_BIN_LOCAL" ]] || die "benchmark binary is not executable: $BENCH_BIN_LOCAL"
    log "prebuild: using $BENCH_BIN_LOCAL"
}

# ---------------------------------------------------------------------------
# Provisioning
# ---------------------------------------------------------------------------
make_client_token() {
    printf 'lance3fs-%s-%s-%s' "$RUN_ID" "$1" "$(date +%s)"
}

role_private_ip() {
    case "$1" in
        client) printf '%s' "${CLIENT_PRIVATE_IP:-}" ;;
        storage1) storage_ip_list | sed -n '1p' ;;
        storage2) storage_ip_list | sed -n '2p' ;;
        storage3) storage_ip_list | sed -n '3p' ;;
        meta) printf '%s' "${META_PRIVATE_IP:-}" ;;
        *) printf '' ;;
    esac
}

role_disk_size() {
    case "$1" in
        client) printf '%s' "$CLIENT_DATA_DISK_SIZE_GB" ;;
        meta) printf '%s' "$META_DATA_DISK_SIZE_GB" ;;
        storage*) printf '%s' "$STORAGE_DATA_DISK_SIZE_GB" ;;
        *) printf '%s' "0" ;;
    esac
}

provision_cluster() {
    validate_common
    if [[ "$CLUSTER_MODE" != "create" ]]; then
        log "provision: CLUSTER_MODE=attach; skipping ECS provisioning"
        return 0
    fi
    if [[ $SKIP_PROVISION == 1 ]]; then
        log "provision: skipped by --skip-provision"
        return 0
    fi
    log "provision: creating 5 Aliyun ECS instances (run_id=$RUN_ID)"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] would create 5x $INSTANCE_TYPE in $ALIYUN_ZONE with $INSTANCE_CHARGE_TYPE/$SPOT_STRATEGY, data disks, and a $MAX_CLUSTER_MINUTES min watchdog"
        for role in client storage1 storage2 storage3 meta; do
            log "[dry-run]   $role name=lance-3fs-${RUN_ID}-${role} private_ip=$(role_private_ip "$role")"
        done
        return 0
    fi
    require_cmd "$ALIYUN_CLI"
    require_cmd jq
    require_cmd ssh
    require_cmd scp
    [[ -n "$VSWITCH_ID" && -n "$SECURITY_GROUP_ID" && -n "$IMAGE_ID" && -n "$KEY_PAIR_NAME" ]] \
        || die "create mode requires VSWITCH_ID, SECURITY_GROUP_ID, IMAGE_ID, KEY_PAIR_NAME"
    [[ -f "$SSH_KEY" ]] || die "SSH_KEY not found: $SSH_KEY"
    ensure_run_dir
    cp -f "$CONFIG_FILE" "$RUN_DIR/config.used.env" 2>/dev/null || true

    local -a roles=(client storage1 storage2 storage3 meta)
    local -a extra_args=()
    if [[ -n "$PROVISION_EXTRA_ARGS" ]]; then
        read -r -a extra_args <<< "$PROVISION_EXTRA_ARGS"
    fi
    RUN_START_EPOCH="$(date +%s)"
    DEADLINE_EPOCH=$((RUN_START_EPOCH + MAX_CLUSTER_MINUTES * 60))
    CREATED=1
    state_write

    local role name private_ip bandwidth instance_id out token
    for role in "${roles[@]}"; do
        deadline_check
        name="lance-3fs-${RUN_ID}-${role}"
        private_ip="$(role_private_ip "$role")"
        bandwidth=0
        [[ "$role" == "client" ]] && bandwidth="$CLIENT_PUBLIC_BANDWIDTH_MBPS"
        token="$(make_client_token "$role")"
        local -a args=(
            RunInstances
            --RegionId "$ALIYUN_REGION"
            --ZoneId "$ALIYUN_ZONE"
            --ImageId "$IMAGE_ID"
            --InstanceType "$INSTANCE_TYPE"
            --VSwitchId "$VSWITCH_ID"
            --SecurityGroupId "$SECURITY_GROUP_ID"
            --InstanceName "$name"
            --HostName "$name"
            --KeyPairName "$KEY_PAIR_NAME"
            --InstanceChargeType "$INSTANCE_CHARGE_TYPE"
            --InternetMaxBandwidthOut "$bandwidth"
            --Amount 1
            --ClientToken "$token"
        )
        if (( bandwidth > 0 )); then
            args+=(--InternetChargeType PayByTraffic)
        fi
        if [[ "$SPOT_STRATEGY" != "NoSpot" ]]; then
            args+=(--SpotStrategy "$SPOT_STRATEGY")
            if [[ "${SPOT_DURATION_HOURS:-0}" != "0" ]]; then
                args+=(--SpotDuration "$SPOT_DURATION_HOURS")
            fi
        fi
        if [[ "$USE_FIXED_PRIVATE_IPS" == "1" && -n "$private_ip" ]]; then
            args+=(--PrivateIpAddress "$private_ip")
        fi
        args+=("${extra_args[@]}")
        log "provision: RunInstances role=$role private_ip=${private_ip:-auto}"
        out="$(run_aliyun "${args[@]}")" || die "RunInstances failed for $role"
        instance_id="$(printf '%s' "$out" | jq -r '.InstanceIdSets.InstanceIdSet[0] // empty')"
        [[ -n "$instance_id" ]] || die "cannot parse InstanceId for $role: $out"
        INSTANCE_IDS+=("$instance_id")
        log "provision: $role -> $instance_id"

        local disk_size disk_id
        disk_size="$(role_disk_size "$role")"
        if [[ "$PROVISION_DATA_DISKS" == "1" && "$disk_size" != "0" ]]; then
            local -a disk_args=(
                CreateDisk
                --RegionId "$ALIYUN_REGION"
                --ZoneId "$ALIYUN_ZONE"
                --DiskName "${name}-data"
                --DiskCategory "$DATA_DISK_CATEGORY"
                --Size "$disk_size"
                --ClientToken "$(make_client_token "$role-disk")"
            )
            if [[ -n "$DATA_DISK_IOPS" ]]; then
                disk_args+=(--ProvisionedIops "$DATA_DISK_IOPS")
            fi
            if [[ -n "$DATA_DISK_EXTRA_ARGS" ]]; then
                read -r -a disk_extra <<< "$DATA_DISK_EXTRA_ARGS"
                disk_args+=("${disk_extra[@]}")
            fi
            log "provision: CreateDisk role=$role size=${disk_size}GiB category=$DATA_DISK_CATEGORY"
            out="$(run_aliyun "${disk_args[@]}")" || die "CreateDisk failed for $role"
            disk_id="$(printf '%s' "$out" | jq -r '.DiskId // empty')"
            [[ -n "$disk_id" ]] || die "cannot parse DiskId for $role: $out"
            DISK_IDS+=("$disk_id")
            run_aliyun AttachDisk \
                --RegionId "$ALIYUN_REGION" \
                --InstanceId "$instance_id" \
                --DiskId "$disk_id" \
                --Device "$DATA_DISK_DEVICE" \
                --DeleteWithInstance true >/dev/null || die "AttachDisk failed for $role/$disk_id"
            log "provision: attached disk $disk_id to $role"
        fi
        state_write
    done

    log "provision: waiting for 5 instances to become Running"
    local ids_json
    ids_json="$(printf '%s\n' "${INSTANCE_IDS[@]}" | jq -R . | jq -s .)"
    local attempt statuses
    for attempt in $(seq 1 90); do
        deadline_check
        out="$(run_aliyun DescribeInstances --RegionId "$ALIYUN_REGION" --InstanceIds "$ids_json")" || true
        statuses="$(printf '%s' "$out" | jq -r '[.Instances.Instance[]? | .Status] | unique | join(",")' 2>/dev/null || true)"
        if [[ "$statuses" == "Running" ]]; then
            break
        fi
        log "provision: wait $attempt/90 statuses=${statuses:-unknown}"
        sleep 5
    done
    [[ "${statuses:-}" == "Running" ]] || die "instances did not reach Running (last statuses=${statuses:-unknown})"

    # Fill discovered IPs (required when fixed private IPs were not used).
    local pub priv
    for i in "${!INSTANCE_IDS[@]}"; do
        local id="${INSTANCE_IDS[$i]}"
        role="${roles[$i]}"
        out="$(run_aliyun DescribeInstances --RegionId "$ALIYUN_REGION" --InstanceIds "[\"$id\"]")" || die "DescribeInstances failed for $id"
        pub="$(printf '%s' "$out" | jq -r '.Instances.Instance[0] | (.PublicIpAddress.IpAddress[0] // .EipAddress.IpAddress // empty)')"
        priv="$(printf '%s' "$out" | jq -r '.Instances.Instance[0] | (.VpcAttributes.PrivateIpAddress.IpAddress[0] // .NetworkInterfaces.NetworkInterface[0].PrimaryIpAddress // empty)')"
        case "$role" in
            client)
                [[ -n "$pub" ]] && CLIENT_PUBLIC_IP="$pub"
                [[ -n "$priv" ]] && CLIENT_PRIVATE_IP="$priv"
                ;;
            storage1|storage2|storage3)
                # Preserve the configured layout when fixed IPs were used.
                if [[ -z "$priv" ]]; then
                    priv="$(role_private_ip "$role")"
                fi
                # Update the corresponding CSV entry when IP was auto-assigned.
                local idx=${role#storage}
                local -a arr=()
                IFS=',' read -r -a arr <<< "$STORAGE_PRIVATE_IPS"
                arr[$((idx - 1))]="$priv"
                STORAGE_PRIVATE_IPS="$(IFS=,; echo "${arr[*]}")"
                ;;
            meta)
                [[ -n "$priv" ]] && META_PRIVATE_IP="$priv"
                ;;
        esac
    done
    CLIENT_SSH_HOST="${CLIENT_SSH_HOST:-${CLIENT_PUBLIC_IP:-}}"
    state_write
    start_watchdog
    log "provision: cluster ready client_public=${CLIENT_PUBLIC_IP:-<none>} deadline_epoch=$DEADLINE_EPOCH"
}

start_watchdog() {
    if [[ "$WATCHDOG" != "1" || "$CLUSTER_MODE" != "create" || "$DESTROY_ON_EXIT" != "1" || $DRY_RUN == 1 ]]; then
        return 0
    fi
    local remaining=$((DEADLINE_EPOCH - $(date +%s)))
    (( remaining > 5 )) || die "cluster deadline too close to start watchdog"
    ensure_run_dir
    # The watchdog is an independent process so a killed local shell still
    # cannot leak rented instances past MAX_CLUSTER_MINUTES.
    nohup bash -c '
        set -u
        sleep "$1"
        state="$2"
        [[ -f "$state" ]] || exit 0
        if grep -q "^DESTROYED=1$" "$state"; then exit 0; fi
        echo "[watchdog] $(date -u +%FT%TZ) budget expired; destroying run"
        CLUSTER_MODE=create BENCH_WATCHDOG=1 bash "$3" --config "$4" --run-id "$5" destroy
    ' _ "$remaining" "$STATE_FILE" "$SCRIPT_DIR/bench_3fs_cluster.sh" "$CONFIG_FILE" "$RUN_ID" > "$WATCHDOG_LOG" 2>&1 &
    WATCHDOG_PID="$!"
    printf '%s\n' "$WATCHDOG_PID" > "$WATCHDOG_PID_FILE"
    log "watchdog: pid=$WATCHDOG_PID will destroy cluster after ${remaining}s if still alive"
}

stop_watchdog() {
    if [[ "${BENCH_WATCHDOG:-0}" == "1" ]]; then
        return 0
    fi
    if [[ -f "$WATCHDOG_PID_FILE" ]]; then
        local pid
        pid="$(cat "$WATCHDOG_PID_FILE" 2>/dev/null || true)"
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            # Terminate the watchdog's child `sleep` first so it does not
            # linger after the watchdog shell is stopped.
            pkill -TERM -P "$pid" 2>/dev/null || true
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
        rm -f "$WATCHDOG_PID_FILE"
    fi
}

destroy_cluster() {
    state_load || { log "destroy: no state file $STATE_FILE; nothing to do"; return 0; }
    CLUSTER_MODE="${STATE[CLUSTER_MODE]:-$CLUSTER_MODE}"
    [[ -n "${STATE[ALIYUN_REGION]:-}" ]] && ALIYUN_REGION="${STATE[ALIYUN_REGION]}"
    [[ -n "${STATE[ALIYUN_PROFILE]:-}" ]] && ALIYUN_PROFILE="${STATE[ALIYUN_PROFILE]}"
    [[ -n "${STATE[CLIENT_PUBLIC_IP]:-}" ]] && CLIENT_PUBLIC_IP="${STATE[CLIENT_PUBLIC_IP]}"
    [[ -n "${STATE[CLIENT_PRIVATE_IP]:-}" ]] && CLIENT_PRIVATE_IP="${STATE[CLIENT_PRIVATE_IP]}"
    [[ -n "${STATE[STORAGE_PRIVATE_IPS]:-}" ]] && STORAGE_PRIVATE_IPS="${STATE[STORAGE_PRIVATE_IPS]}"
    [[ -n "${STATE[META_PRIVATE_IP]:-}" ]] && META_PRIVATE_IP="${STATE[META_PRIVATE_IP]}"
    [[ -n "${STATE[DEADLINE_EPOCH]:-}" ]] && DEADLINE_EPOCH="${STATE[DEADLINE_EPOCH]}"
    [[ -n "${STATE[RUN_START_EPOCH]:-}" ]] && RUN_START_EPOCH="${STATE[RUN_START_EPOCH]}"
    CREATED="${STATE[CREATED]:-$CREATED}"
    if [[ -n "${STATE[INSTANCE_IDS]:-}" ]]; then
        IFS=',' read -r -a INSTANCE_IDS <<< "${STATE[INSTANCE_IDS]}"
    fi
    if [[ -n "${STATE[DISK_IDS]:-}" ]]; then
        IFS=',' read -r -a DISK_IDS <<< "${STATE[DISK_IDS]}"
    fi
    if [[ "$CLUSTER_MODE" != "create" ]]; then
        log "destroy: CLUSTER_MODE=${STATE[CLUSTER_MODE]:-attach}; nothing to destroy"
        return 0
    fi
    if [[ "${STATE[DESTROYED]:-0}" == "1" ]]; then
        log "destroy: run $RUN_ID already destroyed"
        return 0
    fi
    if [[ "${STATE[CREATED]:-0}" != "1" ]]; then
        log "destroy: run $RUN_ID created no resources"
        return 0
    fi
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] destroy instances ${STATE[INSTANCE_IDS]:-} and disks ${STATE[DISK_IDS]:-} for run $RUN_ID"
        return 0
    fi
    stop_watchdog
    require_cmd "$ALIYUN_CLI"
    require_cmd jq
    local -a ids=()
    IFS=',' read -r -a ids <<< "${STATE[INSTANCE_IDS]:-}"
    local -a disks=()
    IFS=',' read -r -a disks <<< "${STATE[DISK_IDS]:-}"
    local id
    # Delete instances first: disks attached with DeleteWithInstance=true are
    # released with the instance; any unattached leftover disk is deleted next.
    for id in "${ids[@]}"; do
        [[ -n "$id" ]] || continue
        log "destroy: DeleteInstance $id --Force true"
        run_aliyun DeleteInstance --RegionId "$ALIYUN_REGION" --InstanceId "$id" --Force true >/dev/null || log "destroy: DeleteInstance $id failed (may be already deleted)"
    done
    if [[ ${#ids[@]} -gt 0 && -n "${ids[0]:-}" ]]; then
        local ids_json attempt out
        ids_json="$(printf '%s\n' "${ids[@]}" | jq -R . | jq -s . 2>/dev/null || echo '[]')"
        for attempt in $(seq 1 24); do
            out="$(run_aliyun DescribeInstances --RegionId "$ALIYUN_REGION" --InstanceIds "$ids_json" 2>/dev/null || true)"
            local count
            count="$(printf '%s' "$out" | jq -r '.Instances.Instance // [] | length' 2>/dev/null || echo 0)"
            [[ "$count" == "0" ]] && break
            sleep 5
        done
    fi
    for id in "${disks[@]}"; do
        [[ -n "$id" ]] || continue
        log "destroy: DeleteDisk $id"
        run_aliyun DeleteDisk --RegionId "$ALIYUN_REGION" --DiskId "$id" >/dev/null || log "destroy: DeleteDisk $id failed (may be already deleted with instance)"
    done
    DESTROYED=1
    state_write
    log "destroy: cluster for run $RUN_ID destroyed; artifacts kept at $RUN_DIR"
}

cleanup_on_exit() {
    local rc=$?
    if [[ "${BENCH_WATCHDOG:-0}" == "1" ]]; then
        exit "$rc"
    fi
    trap - EXIT INT TERM HUP
    # `provision` alone intentionally leaves a successfully created cluster
    # (and its independent deadline watchdog) for follow-up subcommands.
    if [[ $rc -eq 0 && "$COMMAND" == "provision" && "$CLUSTER_MODE" == "create" && "$DESTROY_ON_EXIT" == "1" ]]; then
        log "provision succeeded; watchdog remains armed until deadline or explicit destroy"
        exit 0
    fi
    stop_watchdog
    if [[ $rc -ne 0 && "${KEEP_ON_FAILURE:-0}" == "1" ]]; then
        log "failure (rc=$rc) with KEEP_ON_FAILURE=1; cluster retained for debugging"
    elif [[ "$DESTROY_ON_EXIT" == "1" && "$CLUSTER_MODE" == "create" && "$CREATED" == "1" && ( $rc -ne 0 || "$COMMAND" == "all" ) ]]; then
        destroy_cluster || log "destroy in EXIT trap failed; check Aliyun console and run --run-id $RUN_ID destroy"
    fi
    exit "$rc"
}

# ---------------------------------------------------------------------------
# Bootstrap / restore
# ---------------------------------------------------------------------------
ensure_remote_base() {
    ssh_client "set -e; mkdir -p '$REMOTE_WORK_DIR' '$REMOTE_RESULTS_DIR' '$REMOTE_DATASET_ROOT' '$REMOTE_WORK_DIR/bundle'; mountpoint -q '$REMOTE_3FS_MOUNT'" \
        || die "client remote directory/mount setup failed"
    if [[ "$SKIP_SYSTEM_TUNING" != "1" ]]; then
        ssh_client "set -e; sysctl -w vm.swappiness=0 >/dev/null 2>&1 || true; sysctl -w vm.max_map_count=262144 >/dev/null 2>&1 || true; sysctl -w net.core.rmem_max=134217728 >/dev/null 2>&1 || true; sysctl -w net.core.wmem_max=134217728 >/dev/null 2>&1 || true" || true
    fi
}

upload_bench_binaries() {
    ensure_run_dir
    ssh_client "mkdir -p '$REMOTE_WORK_DIR'" || die "cannot create remote work dir"
    if [[ "$BUILD_MODE" == "local" ]]; then
        prebuild_local
        if [[ -n "$BENCH_BIN_LOCAL" && -x "$BENCH_BIN_LOCAL" ]]; then
            scp_to_client "$BENCH_BIN_LOCAL" "$REMOTE_WORK_DIR/lance-3fs-bench"
            ssh_client "chmod +x '$REMOTE_WORK_DIR/lance-3fs-bench'" || die "failed to install production benchmark binary"
        else
            log "WARN: no local production benchmark binary to upload"
        fi
    else
        log "bootstrap: BUILD_MODE=remote; uploading source and building on client"
        if [[ $DRY_RUN == 1 ]]; then
            log "[dry-run] tar source -> client:$REMOTE_WORK_DIR/src/lance-3fs && cargo build --release -p lance-3fs-cli"
        else
            require_cmd tar
            local archive="$RUN_DIR/lance-3fs-src.tar.gz"
            (cd "$ROOT_DIR" && tar -czf "$archive" --exclude ./target --exclude ./python/target --exclude ./.venv --exclude ./bench-results .)
            ssh_client "mkdir -p '$REMOTE_WORK_DIR/src/lance-3fs'" || die "remote mkdir failed"
            scp_to_client "$archive" "$REMOTE_WORK_DIR/lance-3fs-src.tar.gz"
            ssh_client "set -e; tar -xzf '$REMOTE_WORK_DIR/lance-3fs-src.tar.gz' -C '$REMOTE_WORK_DIR/src/lance-3fs'; cd '$REMOTE_WORK_DIR/src/lance-3fs'; cargo build --release -p lance-3fs-cli; cp target/release/lance-3fs-bench '$REMOTE_WORK_DIR/lance-3fs-bench'; chmod +x '$REMOTE_WORK_DIR/lance-3fs-bench'" \
                || die "remote build failed"
        fi
    fi
    scp_to_client "$SCRIPT_DIR/bench_3fs_run.py" "$REMOTE_WORK_DIR/bench_3fs_run.py"
    if [[ -f "$SCRIPT_DIR/bench_pytorch_dataloader.py" ]]; then
        scp_to_client "$SCRIPT_DIR/bench_pytorch_dataloader.py" "$REMOTE_WORK_DIR/bench_pytorch_dataloader.py"
    fi
    if [[ -n "$LEGACY_BENCH_BIN" && "$UPLOAD_LEGACY_BENCH" == "1" ]]; then
        [[ -f "$LEGACY_BENCH_BIN" ]] || die "LEGACY_BENCH_BIN not found: $LEGACY_BENCH_BIN"
        scp_to_client "$LEGACY_BENCH_BIN" "$REMOTE_WORK_DIR/3fs_bench"
        ssh_client "chmod +x '$REMOTE_WORK_DIR/3fs_bench'" || die "failed to chmod legacy benchmark"
    fi
    ssh_client "chmod +x '$REMOTE_WORK_DIR/'*.sh 2>/dev/null || true; true"
}

upload_bundle_archive() {
    local role="$1" archive="$2" remote_dir="$3"
    local local_path="$OFFLINE_BUNDLE_DIR/$archive"
    [[ -f "$local_path" ]] || die "offline bundle archive not found: $local_path"
    if [[ "$role" == "client" ]]; then
        ssh_client "mkdir -p '$remote_dir'" || die "remote mkdir $remote_dir failed"
        scp_to_client "$local_path" "$remote_dir/$archive"
    else
        local host
        host="$(role_private_ip "$role")"
        ssh_node "$host" "mkdir -p '$remote_dir'" || die "remote mkdir $remote_dir on $host failed"
        scp_to_node "$host" "$local_path" "$remote_dir/$archive"
    fi
}

restore_3fs_bundle() {
    [[ "$RESTORE_3FS_BUNDLE" == "1" ]] || return 0
    local bundle_dir
    bundle_dir="$(cd "$OFFLINE_BUNDLE_DIR" 2>/dev/null && pwd)" || die "OFFLINE_BUNDLE_DIR not found: $OFFLINE_BUNDLE_DIR"
    OFFLINE_BUNDLE_DIR="$bundle_dir"
    log "bootstrap: restoring 3FS offline bundle from $OFFLINE_BUNDLE_DIR"

    local -a roles=(client storage1 storage2 storage3 meta)
    local role ip remote_bundle
    for role in "${roles[@]}"; do
        ip="$(role_private_ip "$role")"
        remote_bundle="/data/3fs_bundle"
        for archive in runtime-libs.tar.gz opt-3fs.tar.gz erdma-patched.tar.gz; do
            upload_bundle_archive "$role" "$archive" "$remote_bundle"
        done
        if [[ "$UPLOAD_3FS_SOURCE" == "1" ]]; then
            upload_bundle_archive "$role" "3fs-src-nobuild.tar.gz" "$remote_bundle"
        fi
        if [[ "$role" == "client" ]]; then
            upload_bundle_archive "$role" "configs-client.tar.gz" "$remote_bundle"
            ssh_client "set -e; tar -xpf '$remote_bundle/runtime-libs.tar.gz' -C /; tar -xpf '$remote_bundle/opt-3fs.tar.gz' -C /; tar -xpf '$remote_bundle/erdma-patched.tar.gz' -C /; modprobe erdma || true; tar -xpf '$remote_bundle/configs-client.tar.gz' -C /; mkdir -p '$REMOTE_3FS_MOUNT' '$REMOTE_DATASET_ROOT' /var/log/3fs; systemctl daemon-reload; systemctl enable --now hf3fs_fuse_main 2>/dev/null || systemctl start hf3fs_fuse_main || true" \
                || die "client 3FS bundle restore failed"
        elif [[ "$role" == "meta" ]]; then
            upload_bundle_archive "$role" "configs-meta.tar.gz" "$remote_bundle"
            upload_bundle_archive "$role" "fdb-7.1.61-debs.tar.gz" "$remote_bundle"
            ssh_node "$ip" "set -e; tar -xpf '$remote_bundle/runtime-libs.tar.gz' -C /; tar -xpf '$remote_bundle/opt-3fs.tar.gz' -C /; tar -xpf '$remote_bundle/erdma-patched.tar.gz' -C /; modprobe erdma || true; tar -xpf '$remote_bundle/configs-meta.tar.gz' -C /; mkdir -p /tmp/fdb-debs /storage/fdb/data /storage/fdb/log /var/log/3fs; tar -xpf '$remote_bundle/fdb-7.1.61-debs.tar.gz' -C /tmp/fdb-debs; dpkg -i /tmp/fdb-debs/foundationdb-clients_*.deb /tmp/fdb-debs/foundationdb-server_*.deb || true; tar -xpf '$remote_bundle/fdb-7.1.61-debs.tar.gz' -C /tmp/fdb-debs; systemctl daemon-reload; systemctl enable --now foundationdb || systemctl start foundationdb || true; systemctl enable --now mgmtd_main || systemctl start mgmtd_main || true; sleep 2; systemctl enable --now meta_main || systemctl start meta_main || true" \
                || die "meta 3FS bundle restore failed"
        else
            upload_bundle_archive "$role" "configs-${role}.tar.gz" "$remote_bundle"
            local mount_cmd=""
            if [[ "$FORMAT_DATA_DISKS" == "1" ]]; then
                mount_cmd="lsblk -o NAME,TYPE | grep -q '^${DATA_DISK_DEVICE##*/}' || true; mkfs.xfs -f -L data1 ${DATA_DISK_DEVICE} 2>/dev/null || true; mkdir -p /storage/data1; mount -o noatime,nodiratime ${DATA_DISK_DEVICE} /storage/data1 2>/dev/null || true;"
            fi
            ssh_node "$ip" "set -e; tar -xpf '$remote_bundle/runtime-libs.tar.gz' -C /; tar -xpf '$remote_bundle/opt-3fs.tar.gz' -C /; tar -xpf '$remote_bundle/erdma-patched.tar.gz' -C /; modprobe erdma || true; tar -xpf '$remote_bundle/configs-${role}.tar.gz' -C /; $mount_cmd mkdir -p /storage/data1/3fs /var/log/3fs; sysctl -w fs.aio-max-nr=67108864 >/dev/null 2>&1 || true; systemctl daemon-reload; systemctl enable --now storage_main || systemctl start storage_main || true" \
                || die "storage $role 3FS bundle restore failed"
        fi
        log "bootstrap: restored 3FS bundle on $role"
    done
    if [[ -n "$BOOTSTRAP_HOOK" ]]; then
        [[ -f "$BOOTSTRAP_HOOK" ]] || die "BOOTSTRAP_HOOK not found: $BOOTSTRAP_HOOK"
        log "bootstrap: running BOOTSTRAP_HOOK=$BOOTSTRAP_HOOK"
        if [[ $DRY_RUN == 1 ]]; then
            log "[dry-run] bash $BOOTSTRAP_HOOK"
        else
            bash "$BOOTSTRAP_HOOK"
        fi
    fi
}

collect_fingerprints() {
    local role ip
    ensure_run_dir
    if [[ $DRY_RUN == 1 ]]; then
        for role in client storage1 storage2 storage3 meta; do
            log "[dry-run] collect fingerprint: $RUN_DIR/fingerprint-${role}.txt"
        done
        return 0
    fi
    {
        echo "== client =="
        ssh_client "set +e; hostname; uname -a; nproc; free -h; ip -br -4 addr; lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT; df -hT '$REMOTE_3FS_MOUNT' /dev/shm; rdma link show; ibv_devinfo; cat /sys/module/erdma/parameters/compat_mode 2>/dev/null; mount | grep '$REMOTE_3FS_MOUNT'; df -hT /dev/shm" 2>&1 || true
    } > "$RUN_DIR/fingerprint-client.txt"
    for role in storage1 storage2 storage3 meta; do
        ip="$(role_private_ip "$role")"
        {
            echo "== $role ($ip) =="
            ssh_node "$ip" "set +e; hostname; uname -a; nproc; free -h; lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT; rdma link show; ibv_devinfo 2>/dev/null | head -20; cat /sys/module/erdma/parameters/compat_mode 2>/dev/null; systemctl is-active mgmtd_main meta_main storage_main foundationdb 2>/dev/null || true; df -hT /storage/data1 /storage/fdb 2>/dev/null || true" 2>&1 || true
        } > "$RUN_DIR/fingerprint-${role}.txt"
    done
}

verify_cluster() {
    log "bootstrap: verifying 3FS/USRBIO readiness"
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] verify /mnt/3fs, eRDMA, and $REMOTE_WORK_DIR/lance-3fs-bench probe --require-3fs --path $REMOTE_3FS_MOUNT"
        return 0
    fi
    ssh_client "set -e; mountpoint -q '$REMOTE_3FS_MOUNT'; test -f '$REMOTE_LIB_PATH'; test -x '$REMOTE_WORK_DIR/lance-3fs-bench'; '$REMOTE_WORK_DIR/lance-3fs-bench' probe --path '$REMOTE_3FS_MOUNT' --lib-path '$REMOTE_LIB_PATH' --require-3fs" \
        || die "cluster readiness verification failed"
    collect_fingerprints
    log "bootstrap: verification passed"
}

wait_ssh_ready() {
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] wait for SSH on client and 4 private nodes"
        return 0
    fi
    require_ssh_config
    local i ip
    for i in $(seq 1 40); do
        if ssh_client "true" >/dev/null 2>&1; then
            break
        fi
        [[ $i == 40 ]] && die "timed out waiting for SSH on client $CLIENT_SSH_HOST"
        sleep 3
    done
    while IFS= read -r ip; do
        [[ -n "$ip" ]] || continue
        for i in $(seq 1 40); do
            if ssh_node "$ip" "true" >/dev/null 2>&1; then
                break
            fi
            [[ $i == 40 ]] && die "timed out waiting for SSH on $ip through client"
            sleep 3
        done
    done < <(storage_ip_list)
    if [[ -n "$META_PRIVATE_IP" ]]; then
        for i in $(seq 1 40); do
            if ssh_node "$META_PRIVATE_IP" "true" >/dev/null 2>&1; then
                break
            fi
            [[ $i == 40 ]] && die "timed out waiting for SSH on meta $META_PRIVATE_IP through client"
            sleep 3
        done
    fi
}

bootstrap_cluster() {
    validate_common
    if [[ $SKIP_BOOTSTRAP == 1 ]]; then
        log "bootstrap: skipped by --skip-bootstrap"
        return 0
    fi
    if [[ "$ASSUME_3FS_READY" == "1" && "$RESTORE_3FS_BUNDLE" != "1" ]]; then
        log "bootstrap: ASSUME_3FS_READY=1; skipping 3FS restore"
    fi
    deadline_check
    ensure_run_dir
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] bootstrap would upload binaries/scripts and collect fingerprints"
        return 0
    fi
    wait_ssh_ready
    ensure_remote_base
    upload_bench_binaries
    restore_3fs_bundle
    verify_cluster
    state_write
}

# ---------------------------------------------------------------------------
# Datasets
# ---------------------------------------------------------------------------
datasets_prepare() {
    validate_common
    if [[ $SKIP_DATASETS == 1 || "$SKIP_DATASETS" == "1" ]]; then
        log "datasets: skipped by --skip-datasets"
        return 0
    fi
    deadline_check
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] datasets would check/create $REMOTE_DATASET_ROOT/$WIDE_DATASET and $REMOTE_DATASET_ROOT/$BLOB_DATASET"
        return 0
    fi
    local wide_path="$REMOTE_DATASET_ROOT/$WIDE_DATASET"
    local blob_path="$REMOTE_DATASET_ROOT/$BLOB_DATASET"
    if ssh_client "test -d '$wide_path' && test -d '$blob_path'"; then
        log "datasets: reusing existing $wide_path and $blob_path"
    else
        if [[ -n "$DATASET_CREATE_CMD" ]]; then
            log "datasets: running DATASET_CREATE_CMD"
            ssh_client "set -e; $DATASET_CREATE_CMD" || die "DATASET_CREATE_CMD failed"
        else
            local remote_legacy="$REMOTE_WORK_DIR/3fs_bench"
            if [[ -z "$LEGACY_BENCH_BIN" ]]; then
                die "datasets missing and LEGACY_BENCH_BIN is not configured; set LEGACY_BENCH_BIN, DATASET_CREATE_CMD, or SKIP_DATASETS=1"
            fi
            ssh_client "test -x '$remote_legacy'" || die "legacy dataset writer not uploaded: $remote_legacy"
            log "datasets: creating ~2 GiB $wide_path via $remote_legacy"
            ssh_client "set -e; '$remote_legacy' write --uri 'file://$wide_path' --rows $WIDE_BIG_ROWS --vec-dim $WIDE_BIG_VEC_DIM --payload-bytes $WIDE_BIG_PAYLOAD_BYTES --files $WIDE_BIG_FILES --page-mb $WIDE_BIG_PAGE_MB" \
                || die "wide_big_ds creation failed"
            log "datasets: creating ~1 GiB $blob_path via $remote_legacy"
            local blob_payload_bytes=$((BLOB_BIG_BLOB_MB * 1024 * 1024))
            ssh_client "set -e; '$remote_legacy' write --uri 'file://$blob_path' --rows $BLOB_BIG_ROWS --vec-dim 1 --payload-bytes $blob_payload_bytes --files $BLOB_BIG_FILES --page-mb $BLOB_BIG_PAGE_MB" \
                || die "blob_big_ds creation failed"
        fi
    fi
    ssh_client "du -sh '$wide_path' '$blob_path'" | tee "$RUN_DIR/datasets.txt" || true
    log "datasets: ready"
}

# ---------------------------------------------------------------------------
# Benchmark run / PyTorch / report
# ---------------------------------------------------------------------------
run_matrix() {
    validate_common
    if [[ $SKIP_RUN == 1 ]]; then
        log "run: skipped by --skip-run"
        return 0
    fi
    deadline_check
    ensure_run_dir
    local out_dir="$RUN_DIR"
    local -a args=(
        python3 "$SCRIPT_DIR/bench_3fs_run.py"
        --run-id "$RUN_ID"
        --client-public-ip "${CLIENT_PUBLIC_IP:-$CLIENT_SSH_HOST}"
        --storage-ips "$STORAGE_PRIVATE_IPS"
        --ssh-key "$SSH_KEY"
        --ssh-user "$SSH_USER"
        --mount "$REMOTE_3FS_MOUNT"
        --dataset-root "$REMOTE_DATASET_ROOT"
        --wide-name "$WIDE_DATASET"
        --blob-name "$BLOB_DATASET"
        --take-counts "$BENCH_TAKE_COUNTS"
        --backends "$BENCH_BACKENDS"
        --prod-bin "$REMOTE_WORK_DIR/lance-3fs-bench"
        --shards "$BENCH_SHARDS"
        --iov-mb "$BENCH_IOV_MB"
        --entries "$BENCH_ENTRIES"
        --batch-ranges "$BENCH_BATCH_RANGES"
        --batch-bytes-mb "$BENCH_BATCH_BYTES_MB"
        --reps "$BENCH_REPS"
        --timeout "$BENCH_TIMEOUT_SECONDS"
        --deadline-epoch "$DEADLINE_EPOCH"
        --out-dir "$out_dir"
    )
    if [[ -n "$LEGACY_BENCH_BIN" ]]; then
        args+=(--legacy-bin "$REMOTE_WORK_DIR/3fs_bench")
    else
        args+=(--legacy-bin "")
    fi
    if [[ "$DROP_CACHES" == "1" ]]; then
        args+=(--drop-caches)
    else
        args+=(--no-drop-caches)
    fi
    if [[ $DRY_RUN == 1 ]]; then
        args+=(--dry-run)
    fi
    log "run: matrix driver starting (out_dir=$out_dir)"
    "${args[@]}"
}

run_pytorch_bench() {
    [[ "$PYTHON_BENCH" == "1" ]] || return 0
    deadline_check
    if [[ $DRY_RUN == 1 ]]; then
        log "[dry-run] python3 $REMOTE_WORK_DIR/bench_pytorch_dataloader.py --uri threefs://$REMOTE_DATASET_ROOT/$WIDE_DATASET --columns id,vec --epochs $PYTHON_BENCH_EPOCHS --batch-size $PYTHON_BENCH_BATCH_SIZE --workers $PYTHON_BENCH_WORKERS --out $REMOTE_RESULTS_DIR/pytorch_bench_${RUN_ID}.jsonl"
        return 0
    fi
    ssh_client "python3 '$REMOTE_WORK_DIR/bench_pytorch_dataloader.py' --uri 'threefs://$REMOTE_DATASET_ROOT/$WIDE_DATASET' --columns id,vec --epochs $PYTHON_BENCH_EPOCHS --batch-size $PYTHON_BENCH_BATCH_SIZE --workers $PYTHON_BENCH_WORKERS --out '$REMOTE_RESULTS_DIR/pytorch_bench_${RUN_ID}.jsonl'" \
        || die "PyTorch dataloader benchmark failed"
    scp_to_client "$REMOTE_RESULTS_DIR/pytorch_bench_${RUN_ID}.jsonl" "$RUN_DIR/pytorch_bench.jsonl" || true
}

print_report() {
    log "artifacts: $RUN_DIR"
    if [[ -f "$RUN_DIR/summary.md" ]]; then
        sed -n '1,120p' "$RUN_DIR/summary.md"
    else
        log 'summary.md not generated yet (run the run subcommand first)'
    fi
}

run_all() {
    validate_common
    if [[ "$CLUSTER_MODE" == "create" ]]; then
        # Build before renting so compile time is not billed.
        prebuild_local
    fi
    preflight_cluster
    provision_cluster
    bootstrap_cluster
    datasets_prepare
    run_matrix
    run_pytorch_bench
    print_report
}

# ---------------------------------------------------------------------------
# Main dispatch / trap
# ---------------------------------------------------------------------------
case "$COMMAND" in
    plan) print_plan ;;
    status) print_status ;;
    report) print_report ;;
    preflight) preflight_cluster ;;
    provision)
        trap cleanup_on_exit EXIT INT TERM HUP
        provision_cluster
        ;;
    bootstrap) bootstrap_cluster ;;
    datasets) datasets_prepare ;;
    run) run_matrix; run_pytorch_bench ;;
    destroy) destroy_cluster ;;
    all)
        trap cleanup_on_exit EXIT INT TERM HUP
        run_all
        ;;
    *) die "unknown command: $COMMAND (try --help)" ;;
esac

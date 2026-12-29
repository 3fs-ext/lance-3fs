#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
"""Run the M4 lance-3fs cloud benchmark matrix over SSH.

This helper is intentionally independent of the cloud provisioning layer. It
talks to an already-reachable 5-node topology:

    client  <- public SSH entry, FUSE mount + benchmark process
    storage1..3 <- private IPs, SSH via ProxyJump through client
    meta    <- private IP, SSH via ProxyJump through client

It can drive two benchmark binaries:

* `lance-3fs-bench` (production connector in this repository), using
  `bench --uri ... --take-batch N` and parsing its `[BENCH]` output.
* the archived `3fs_bench` harness (optional, for FUSE / usrbio-pr1 /
  usrbio-pr2 comparison and for dataset creation), parsing its JSON lines.

Every case runs in a fresh SSH/process invocation with page caches dropped on
the client and storage nodes by default, and each invocation is wrapped with
bash `time` so client CPU user/sys seconds are recorded alongside throughput.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import shlex
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def normalize_backend(name: str) -> str:
    """Canonical internal backend name (`usrbio_pr1`, `usrbio_pr2`, ...)."""
    return name.strip().replace("-", "_")


def log(msg: str) -> None:
    print(f"[bench] {msg}", flush=True)


def parse_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def parse_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def median_or_none(values: list[float]) -> float | None:
    if not values:
        return None
    return statistics.median(values)


def fmt_num(value: float | int | None, digits: int = 3) -> str:
    if value is None:
        return "-"
    if isinstance(value, int):
        return str(value)
    return f"{value:.{digits}f}"


class BenchmarkRunner:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.ssh_base = [
            "ssh",
            "-i",
            args.ssh_key,
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "UserKnownHostsFile=/dev/null",
            "-o",
            "ConnectTimeout=20",
            "-o",
            "ServerAliveInterval=30",
        ]
        self.storage_ips = [x.strip() for x in args.storage_ips.split(",") if x.strip()]
        self.cases = self._build_cases()

    def _build_cases(self) -> list[dict[str, Any]]:
        counts = [int(x) for x in self.args.take_counts.split(",") if x.strip()]
        cases: list[dict[str, Any]] = [
            {
                "name": "wide_big_vec_scan",
                "kind": "scan",
                "dataset": "wide",
                "project": "vec",
                "take_batch": 1,
            },
            {
                "name": "blob_big_payload_scan",
                "kind": "scan",
                "dataset": "blob",
                "project": "payload",
                "take_batch": 1,
            },
        ]
        for i, count in enumerate(counts):
            cases.append(
                {
                    "name": f"wide_big_take_{count}",
                    "kind": "take",
                    "dataset": "wide",
                    "project": "vec",
                    "count": count,
                    "seed": 42 + i,
                    "take_batch": count,
                }
            )
        return cases

    def _dataset_name(self, kind: str) -> str:
        return self.args.wide_name if kind == "wide" else self.args.blob_name

    def _dataset_path(self, dataset_key: str) -> str:
        name = self._dataset_name(dataset_key)
        return f"{self.args.dataset_root.rstrip('/')}/{name}"

    def _file_uri(self, dataset_key: str) -> str:
        return "file://" + self._dataset_path(dataset_key)

    def _threefs_uri(self, dataset_key: str) -> str:
        return "threefs://" + self._dataset_path(dataset_key)

    def _legacy_threefs_uri(self, dataset_key: str) -> str:
        path = self._dataset_path(dataset_key)
        mount = self.args.mount.rstrip("/")
        if path == mount:
            rel = ""
        elif path.startswith(mount + "/"):
            rel = path[len(mount) + 1 :]
        else:
            rel = path.lstrip("/")
        return "3fs:///" + rel

    def _ssh_client_argv(self, remote_cmd: str) -> list[str]:
        return self.ssh_base + [
            f"{self.args.ssh_user}@{self.args.client_public_ip}",
            remote_cmd,
        ]

    def _ssh_node_argv(self, host: str, remote_cmd: str) -> list[str]:
        key = shlex.quote(self.args.ssh_key)
        proxy = (
            "ProxyCommand=ssh -i "
            + key
            + " -o BatchMode=yes -o StrictHostKeyChecking=no"
            + " -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20"
            + f" -W %h:%p {self.args.ssh_user}@{self.args.client_public_ip}"
        )
        return self.ssh_base + [
            "-o",
            proxy,
            f"{self.args.ssh_user}@{host}",
            remote_cmd,
        ]

    def _run_ssh(
        self,
        host: str | None,
        remote_cmd: str,
        timeout: int,
    ) -> tuple[int, str, str, bool]:
        argv = (
            self._ssh_client_argv(remote_cmd)
            if host is None
            else self._ssh_node_argv(host, remote_cmd)
        )
        try:
            proc = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            return proc.returncode, proc.stdout, proc.stderr, False
        except subprocess.TimeoutExpired as exc:
            stdout = exc.stdout or ""
            stderr = exc.stderr or ""
            if isinstance(stdout, bytes):
                stdout = stdout.decode(errors="replace")
            if isinstance(stderr, bytes):
                stderr = stderr.decode(errors="replace")
            return 124, stdout, stderr, True

    def _dry(self, argv: list[str]) -> None:
        log("[dry-run] " + shlex.join(argv))

    def drop_caches(self) -> list[str]:
        """Drop page caches on client + storage nodes before a cold run."""
        if not self.args.drop_caches:
            return []
        remote = "sync; echo 3 > /proc/sys/vm/drop_caches"
        errors: list[str] = []

        def do(host: str | None, label: str) -> str | None:
            argv = (
                self._ssh_client_argv(remote)
                if host is None
                else self._ssh_node_argv(host, remote)
            )
            if self.args.dry_run:
                self._dry(argv)
                return None
            rc, _, err, timed_out = self._run_ssh(host, remote, timeout=60)
            if rc != 0 or timed_out:
                return f"{label}: rc={rc} {err.strip()[:200]}"
            return None

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(do, None, "client")]
            for ip in self.storage_ips:
                futures.append(pool.submit(do, ip, f"storage@{ip}"))
            for fut in futures:
                result = fut.result()
                if result:
                    errors.append(result)
        return errors

    def shm_used_kb(self) -> int | None:
        if self.args.dry_run:
            return None
        rc, out, _err, timed_out = self._run_ssh(
            None,
            "df -Pk /dev/shm 2>/dev/null | awk 'NR==2 {print $3}'",
            timeout=30,
        )
        if rc != 0 or timed_out:
            return None
        try:
            return int(out.strip().splitlines()[-1])
        except (ValueError, IndexError):
            return None

    def _time_wrap(self, cmd: str) -> str:
        # bash TIMEFORMAT writes to stderr and works without the external
        # `/usr/bin/time` package on minimal cloud images.
        script = (
            'TIMEFORMAT="__CPU_USER__=%U __CPU_SYS__=%S __CPU_REAL__=%R"; time '
            + cmd
        )
        return "bash -lc " + shlex.quote(script)

    @staticmethod
    def _parse_time(stderr: str) -> dict[str, float | None]:
        def grab(key: str) -> float | None:
            match = re.search(rf"{re.escape(key)}=([0-9.]+)", stderr)
            return float(match.group(1)) if match else None

        user = grab("__CPU_USER__")
        sys_ = grab("__CPU_SYS__")
        real = grab("__CPU_REAL__")
        cpu_ms = (user + sys_) * 1000.0 if user is not None and sys_ is not None else None
        return {
            "cpu_user_s": user,
            "cpu_sys_s": sys_,
            "cpu_real_s": real,
            "client_cpu_ms": cpu_ms,
        }

    def _legacy_argv(self, case: dict[str, Any], backend: str) -> list[str]:
        binary = self.args.legacy_bin
        if not binary:
            raise ValueError("legacy benchmark binary is not configured")
        if backend == "fuse":
            uri = self._file_uri(case["dataset"])
        else:
            uri = self._legacy_threefs_uri(case["dataset"])
        legacy_backend = backend.replace("_", "-")
        argv = [
            binary,
            case["kind"],
            "--uri",
            uri,
            "--backend",
            legacy_backend,
            "--mount",
            self.args.mount,
            "--runs",
            "1",
        ]
        if case.get("project"):
            argv += ["--project", case["project"]]
        if case["kind"] == "take":
            argv += [
                "--count",
                str(case["count"]),
                "--seed",
                str(case.get("seed", 42)),
            ]
        if backend != "fuse":
            argv += [
                "--shards",
                str(self.args.shards),
                "--iov-mb",
                str(self.args.iov_mb),
                "--entries",
                str(self.args.entries),
            ]
            if legacy_backend == "usrbio-pr2":
                argv += [
                    "--batch-ranges",
                    str(self.args.batch_ranges),
                    "--batch-bytes-mb",
                    str(self.args.batch_bytes_mb),
                ]
        return argv

    def _prod_argv(self, case: dict[str, Any], backend: str) -> list[str]:
        binary = self.args.prod_bin
        if not binary:
            raise ValueError("production benchmark binary is not configured")
        if backend == "fuse":
            uri = self._file_uri(case["dataset"])
        else:
            uri = self._threefs_uri(case["dataset"])
        # Production CLI takes the same pool/batch knobs as the legacy harness
        # so `threefs_prod` and artifact baselines are comparable.
        take_batch = case.get("count", 1) if case["kind"] == "take" else case.get("take_batch", 1)
        argv = [
            binary,
            "bench",
            "--uri",
            uri,
            "--take-batch",
            str(take_batch),
            "--mode",
            str(case["kind"]),
            "--shards",
            str(self.args.shards),
            "--iov-mb",
            str(self.args.iov_mb),
            "--entries",
            str(self.args.entries),
            "--batch-ranges",
            str(self.args.batch_ranges),
            "--batch-bytes-mb",
            str(self.args.batch_bytes_mb),
        ]
        if case.get("project"):
            argv += ["--project", case["project"]]
        if case["kind"] == "take":
            argv += ["--seed", str(case.get("seed", 42))]
        return argv

    @staticmethod
    def _parse_legacy(stdout: str) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        for line in stdout.splitlines():
            line = line.strip()
            if line.startswith("{") and line.endswith("}"):
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        if not rows:
            raise ValueError("legacy benchmark did not emit a JSON result line")
        return rows[-1]

    @staticmethod
    def _parse_prod(stdout: str) -> dict[str, Any]:
        parsed: dict[str, Any] = {}
        for line in stdout.splitlines():
            line = line.strip()
            if not line.startswith("[BENCH]"):
                continue
            match = re.match(r"\[BENCH\]\s+(\w+)(.*)$", line)
            if not match:
                continue
            kind = match.group(1)
            kv = dict(re.findall(r"(\w+)=([^\s]+)", match.group(2)))
            if kind == "scan":
                parsed["scan_rows"] = parse_int(kv.get("rows"))
                parsed["scan_elapsed_ms"] = parse_float(kv.get("elapsed_ms"))
            elif kind == "take":
                parsed["take_rows"] = parse_int(kv.get("rows"))
                parsed["take_elapsed_ms"] = parse_float(kv.get("elapsed_ms"))
            elif kind == "io":
                for key in (
                    "read_iops",
                    "read_bytes",
                    "write_iops",
                    "written_bytes",
                ):
                    if key in kv:
                        parsed[key] = parse_int(kv[key])
            elif kind in ("pools", "zc_ranges"):
                parsed[f"{kind}_raw"] = line
        if "scan_elapsed_ms" not in parsed and "take_elapsed_ms" not in parsed:
            raise ValueError("production benchmark did not emit [BENCH] scan/take lines")
        return parsed

    def _remote_exec(
        self,
        argv: list[str],
        timeout: int,
    ) -> tuple[str, int, str, str, bool, dict[str, float | None]]:
        cmd = shlex.join(argv)
        timed = self._time_wrap(cmd)
        if self.args.dry_run:
            self._dry(self._ssh_client_argv(timed))
            return cmd, 0, "", "", False, {
                "cpu_user_s": None,
                "cpu_sys_s": None,
                "cpu_real_s": None,
                "client_cpu_ms": None,
            }
        t0 = time.time()
        rc, out, err, timed_out = self._run_ssh(None, timed, timeout=timeout)
        del t0
        return cmd, rc, out, err, timed_out, self._parse_time(err)

    def run_case(
        self,
        case: dict[str, Any],
        backend: str,
        rep: int,
    ) -> dict[str, Any]:
        driver = ""
        warmup_errors = self.drop_caches()
        if backend == "threefs_prod" or (backend == "fuse" and not self.args.legacy_bin):
            driver = "prod"
            argv = self._prod_argv(case, backend)
        else:
            driver = "legacy"
            legacy_backend = backend
            argv = self._legacy_argv(case, legacy_backend)
        record: dict[str, Any] = {
            "run_id": self.args.run_id,
            "case": case["name"],
            "kind": case["kind"],
            "dataset": case["dataset"],
            "project": case.get("project"),
            "backend": backend,
            "driver": driver,
            "rep": rep,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "drop_cache_errors": warmup_errors,
            "status": "ok",
        }
        cmd, rc, out, err, timed_out, time_metrics = self._remote_exec(
            argv, timeout=self.args.timeout
        )
        record["cmd"] = cmd
        record.update(time_metrics)
        if self.args.dry_run:
            record["status"] = "planned"
            return record
        if timed_out:
            record["status"] = "timeout"
            record["error"] = f"command timed out after {self.args.timeout}s"
        elif rc != 0:
            record["status"] = "error"
            record["error"] = f"rc={rc}"
        if record["status"] == "ok":
            try:
                parsed = (
                    self._parse_prod(out)
                    if driver == "prod"
                    else self._parse_legacy(out)
                )
                record.update(parsed)
                if driver == "legacy":
                    elapsed = parse_float(parsed.get("elapsed_ms"))
                    record["elapsed_ms"] = elapsed
                    if case["kind"] == "scan":
                        record["throughput_mib_s"] = parse_float(parsed.get("mb_per_s"))
                    elif case["kind"] == "take":
                        rows = parse_int(parsed.get("returned_rows"), case.get("count", 1))
                        if elapsed is not None and rows > 0:
                            record["latency_us_per_row"] = elapsed * 1000.0 / rows
                    record["read_bytes"] = parse_int(parsed.get("store_read_bytes"))
                    record["read_iops"] = parse_int(parsed.get("store_read_iops"))
                    record["alloc_failures"] = parse_int(parsed.get("usrbio_alloc_failures"))
                    record["prep_failures"] = parse_int(parsed.get("usrbio_prep_failures"))
                else:
                    if case["kind"] == "scan":
                        elapsed = parsed.get("scan_elapsed_ms")
                        record["elapsed_ms"] = elapsed
                        read_bytes = parse_int(parsed.get("read_bytes"))
                        if elapsed and elapsed > 0 and read_bytes > 0:
                            record["throughput_mib_s"] = (read_bytes / 1048576.0) / (elapsed / 1000.0)
                    else:
                        elapsed = parsed.get("take_elapsed_ms")
                        record["elapsed_ms"] = elapsed
                        rows = parse_int(parsed.get("take_rows"), case.get("count", 1))
                        if elapsed is not None and rows > 0:
                            record["latency_us_per_row"] = elapsed * 1000.0 / rows
                    record["read_bytes"] = parse_int(parsed.get("read_bytes"))
                    record["read_iops"] = parse_int(parsed.get("read_iops"))
            except Exception as exc:  # parse errors should be recorded, not hidden
                record["status"] = "parse_error"
                record["error"] = str(exc)
                record["stdout"] = out[-2000:]
                record["stderr"] = err[-2000:]
        else:
            record["stdout"] = out[-2000:]
            record["stderr"] = err[-2000:]
        if not self.args.dry_run:
            log(
                f"{case['name']} backend={backend} rep={rep} status={record['status']} "
                f"elapsed_ms={fmt_num(record.get('elapsed_ms'))} "
                f"throughput_mib_s={fmt_num(record.get('throughput_mib_s'))}"
            )
        return record

    def run_all(self, raw_path: Path) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        if self.args.dry_run:
            for case in self.cases:
                for backend in self.args.backends:
                    try:
                        if backend == "threefs_prod" or (backend == "fuse" and not self.args.legacy_bin):
                            self._prod_argv(case, backend)
                        else:
                            if not self.args.legacy_bin:
                                continue
                            self._legacy_argv(case, backend)
                    except Exception as exc:
                        log(f"skip dry-run {case['name']}/{backend}: {exc}")
                        continue
                    rows.append(self.run_case(case, backend, 1))
            return rows

        shm_before = self.shm_used_kb()
        with raw_path.open("w", encoding="utf-8") as fout:
            for case in self.cases:
                for backend in self.args.backends:
                    if backend in {"usrbio_pr1", "usrbio_pr2", "usrbio_baseline"} and not self.args.legacy_bin:
                        record = {
                            "run_id": self.args.run_id,
                            "case": case["name"],
                            "backend": backend,
                            "driver": "legacy",
                            "rep": 0,
                            "status": "skipped",
                            "error": "legacy benchmark binary not configured",
                        }
                        rows.append(record)
                        fout.write(json.dumps(record, sort_keys=True) + "\n")
                        fout.flush()
                        continue
                    for rep in range(1, self.args.reps + 1):
                        if self.args.deadline_epoch:
                            remaining = self.args.deadline_epoch - int(time.time())
                            if remaining <= 0:
                                record = {
                                    "run_id": self.args.run_id,
                                    "case": case["name"],
                                    "backend": backend,
                                    "rep": rep,
                                    "status": "deadline_exceeded",
                                    "error": "cluster time budget exhausted",
                                }
                                rows.append(record)
                                fout.write(json.dumps(record, sort_keys=True) + "\n")
                                fout.flush()
                                log("deadline exceeded; stopping matrix")
                                return rows
                        record = self.run_case(case, backend, rep)
                        rows.append(record)
                        fout.write(json.dumps(record, sort_keys=True) + "\n")
                        fout.flush()
        shm_after = self.shm_used_kb()
        meta = {
            "shm_used_kb_before": shm_before,
            "shm_used_kb_after": shm_after,
            "shm_residual_kb": (
                None
                if shm_before is None or shm_after is None
                else shm_after - shm_before
            ),
        }
        (raw_path.parent / "runtime_meta.json").write_text(
            json.dumps(meta, indent=2, sort_keys=True) + "\n"
        )
        return rows

    def run_mock(self, raw_path: Path) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        with raw_path.open("w", encoding="utf-8") as fout:
            for case in self.cases:
                for backend in self.args.backends:
                    if backend in {"usrbio_pr1", "usrbio_pr2", "usrbio_baseline"} and not self.args.legacy_bin:
                        continue
                    for rep in range(1, self.args.reps + 1):
                        base_ms = 800.0 if case["kind"] == "scan" else 120.0
                        elapsed = base_ms + rep * 3.0 + (0 if backend == "threefs_prod" else 10.0)
                        record: dict[str, Any] = {
                            "run_id": self.args.run_id,
                            "case": case["name"],
                            "kind": case["kind"],
                            "backend": backend,
                            "driver": "mock",
                            "rep": rep,
                            "status": "ok",
                            "elapsed_ms": elapsed,
                            "read_bytes": 2 * 1024 * 1024 * 1024,
                            "read_iops": 160,
                            "client_cpu_ms": 250.0 + rep,
                            "alloc_failures": 0,
                            "prep_failures": 0,
                        }
                        if case["kind"] == "scan":
                            record["throughput_mib_s"] = (
                                record["read_bytes"] / 1048576.0 / (elapsed / 1000.0)
                            )
                        else:
                            record["latency_us_per_row"] = elapsed * 1000.0 / case["count"]
                        rows.append(record)
                        fout.write(json.dumps(record, sort_keys=True) + "\n")
            fout.flush()
        return rows


def write_summary(out_dir: Path, rows: list[dict[str, Any]], args: argparse.Namespace) -> None:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        if row.get("status") == "ok":
            groups.setdefault((row.get("case", "-"), row.get("backend", "-")), []).append(row)
    lines = [
        "# lance-3fs M4 benchmark summary",
        "",
        f"- run_id: `{args.run_id}`",
        f"- generated_at: `{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}`",
        f"- client: `{args.client_public_ip}`",
        f"- storage: `{args.storage_ips}`",
        f"- dataset_root: `{args.dataset_root}`",
        f"- reps: `{args.reps}`",
        f"- backends: `{','.join(args.backends)}`",
        "",
        "| Case | Backend | Driver | n | Median elapsed ms | Median MiB/s | Median us/row | Median client CPU ms | Median read_bytes | alloc/prep failures |",
        "| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
    ]
    case_order = []
    for row in rows:
        if row.get("case") not in case_order:
            case_order.append(row.get("case"))
    backend_order = [b for b in args.backends]
    for case in case_order:
        for backend in backend_order:
            group = groups.get((case, backend), [])
            if not group:
                continue
            elapsed = [float(r["elapsed_ms"]) for r in group if r.get("elapsed_ms") is not None]
            mbps = [float(r["throughput_mib_s"]) for r in group if r.get("throughput_mib_s") is not None]
            lat = [float(r["latency_us_per_row"]) for r in group if r.get("latency_us_per_row") is not None]
            cpu = [float(r["client_cpu_ms"]) for r in group if r.get("client_cpu_ms") is not None]
            read_bytes = [float(r["read_bytes"]) for r in group if r.get("read_bytes") is not None]
            has_alloc = any(r.get("alloc_failures") is not None for r in group)
            has_prep = any(r.get("prep_failures") is not None for r in group)
            alloc_fail = sum(int(r.get("alloc_failures") or 0) for r in group) if has_alloc else None
            prep_fail = sum(int(r.get("prep_failures") or 0) for r in group) if has_prep else None
            failures = (
                f"{alloc_fail}/{prep_fail}"
                if has_alloc and has_prep
                else "-"
            )
            driver = group[0].get("driver", "-")
            lines.append(
                "| {case} | {backend} | {driver} | {n} | {elapsed} | {mbps} | {lat} | {cpu} | {rb} | {af} |".format(
                    case=case,
                    backend=backend,
                    driver=driver,
                    n=len(group),
                    elapsed=fmt_num(median_or_none(elapsed)),
                    mbps=fmt_num(median_or_none(mbps)),
                    lat=fmt_num(median_or_none(lat), 2),
                    cpu=fmt_num(median_or_none(cpu), 2),
                    rb=fmt_num(median_or_none(read_bytes), 0),
                    af=failures,
                    pf="",
                )
            )
    errors = [r for r in rows if r.get("status") not in ("ok", "skipped")]
    skipped = [r for r in rows if r.get("status") == "skipped"]
    lines += [
        "",
        "## Notes",
        "",
        "- `prod` driver: `lance-3fs-bench bench --uri ... --take-batch N`; scan and take metrics are parsed from `[BENCH]` lines.",
        "- `legacy` driver: archived `3fs_bench` JSON result; used for FUSE / usrbio-pr1 / usrbio-pr2 comparison when configured.",
        "- `client CPU ms` is bash `time` user+sys seconds around the remote benchmark process.",
        "- `alloc/prep failures` are recorded when the benchmark output exposes them; `0/0` means observed zero, `-` means unavailable in that driver output.",
        f"- successful rows: {len(rows) - len(errors) - len(skipped)}; errors: {len(errors)}; skipped: {len(skipped)}",
    ]
    if errors:
        lines.append(f"- first error: `{errors[0].get('error', '')}`")
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n")
    (out_dir / "manifest.json").write_text(
        json.dumps(
            {
                "run_id": args.run_id,
                "client_public_ip": args.client_public_ip,
                "storage_ips": args.storage_ips,
                "dataset_root": args.dataset_root,
                "mount": args.mount,
                "backends": args.backends,
                "reps": args.reps,
                "cases": args.take_counts,
                "raw_file": str(out_dir / "raw.jsonl"),
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    log(f"wrote {out_dir / 'summary.md'} and {out_dir / 'raw.jsonl'}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default=env("RUN_ID", "manual"))
    p.add_argument("--client-public-ip", default=env("CLIENT_PUBLIC_IP"))
    p.add_argument("--storage-ips", default=env("STORAGE_PRIVATE_IPS", "10.0.1.1,10.0.1.2,10.0.1.3"))
    p.add_argument("--ssh-key", default=env("SSH_KEY"))
    p.add_argument("--ssh-user", default=env("SSH_USER", "root"))
    p.add_argument("--mount", default=env("REMOTE_3FS_MOUNT", "/mnt/3fs"))
    p.add_argument("--dataset-root", default=env("REMOTE_DATASET_ROOT", "/mnt/3fs/bench"))
    p.add_argument("--wide-name", default=env("WIDE_DATASET", "wide_big_ds"))
    p.add_argument("--blob-name", default=env("BLOB_DATASET", "blob_big_ds"))
    p.add_argument("--take-counts", default=env("BENCH_TAKE_COUNTS", "1024,4096"))
    p.add_argument("--backends", type=lambda s: [normalize_backend(x) for x in s.split(",") if x.strip()],
                   default=[normalize_backend(x) for x in env("BENCH_BACKENDS", "fuse,threefs_prod,usrbio_pr2").split(",") if x.strip()])
    p.add_argument("--prod-bin", default=env("REMOTE_PROD_BENCH_BIN", "/data/bench/lance-3fs-bench"))
    p.add_argument("--legacy-bin", default=env("REMOTE_LEGACY_BENCH_BIN", ""))
    p.add_argument("--shards", type=int, default=parse_int(env("BENCH_SHARDS", "32"), 32))
    p.add_argument("--iov-mb", type=int, default=parse_int(env("BENCH_IOV_MB", "64"), 64))
    p.add_argument("--entries", type=int, default=parse_int(env("BENCH_ENTRIES", "2048"), 2048))
    p.add_argument("--batch-ranges", type=int, default=parse_int(env("BENCH_BATCH_RANGES", "64"), 64))
    p.add_argument("--batch-bytes-mb", type=int, default=parse_int(env("BENCH_BATCH_BYTES_MB", "16"), 16))
    p.add_argument("--reps", type=int, default=parse_int(env("BENCH_REPS", "3"), 3))
    p.add_argument("--timeout", type=int, default=parse_int(env("BENCH_TIMEOUT_SECONDS", "600"), 600))
    p.add_argument("--deadline-epoch", type=int, default=parse_int(env("DEADLINE_EPOCH", "0"), 0))
    p.add_argument("--out-dir", default=env("BENCH_OUT_DIR", "."))
    p.add_argument("--drop-caches", dest="drop_caches", action="store_true", default=env("DROP_CACHES", "1") not in ("0", "false", "False"))
    p.add_argument("--no-drop-caches", dest="drop_caches", action="store_false")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--mock", action="store_true", help="generate deterministic local fixture output without SSH")
    return p


def main() -> int:
    args = build_parser().parse_args()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_path = out_dir / "raw.jsonl"
    if args.mock:
        runner = BenchmarkRunner(args)
        rows = runner.run_mock(raw_path)
        write_summary(out_dir, rows, args)
        return 0
    if args.dry_run:
        runner = BenchmarkRunner(args)
        rows = runner.run_all(raw_path)
        # In dry-run, do not leave fake raw data; emit the planned commands.
        (out_dir / "dry_run_plan.json").write_text(
            json.dumps(rows, indent=2, sort_keys=True) + "\n"
        )
        log(f"dry-run plan written to {out_dir / 'dry_run_plan.json'}")
        return 0
    if not args.ssh_key or not args.client_public_ip:
        log("error: --ssh-key and --client-public-ip are required unless --dry-run/--mock")
        return 2
    runner = BenchmarkRunner(args)
    rows = runner.run_all(raw_path)
    write_summary(out_dir, rows, args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

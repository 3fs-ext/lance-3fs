#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
"""Optional PyTorch StatefulDataLoader throughput benchmark for M4.

Run this on the 3FS client after building/installing the lockstep
`lance` + `lance_3fs` Python packages and `torch` (and optionally
`torchdata` for StatefulDataLoader). It uses `ThreeFsBatchDataset` with
spawn workers, so each worker lazily creates its own fork-safe USRBIO Session.

Example:
  python3 bench_pytorch_dataloader.py \
    --uri threefs:///mnt/3fs/bench/wide_big_ds \
    --columns id,vec --batch-size 128 --workers 2 --epochs 3 \
    --out /data/results/pytorch_bench.jsonl
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import sys
import time
from pathlib import Path
from typing import Any

def _load_stateful_loader():
    try:
        from torchdata.stateful_dataloader import StatefulDataLoader  # type: ignore

        return StatefulDataLoader, "torchdata.stateful_dataloader.StatefulDataLoader"
    except Exception:
        return None, None


def _load_torch():
    try:
        import torch  # type: ignore

        return torch
    except Exception as exc:
        raise SystemExit(
            "torch is not installed on this client; install torch (and optionally "
            "torchdata) with the lockstep lance/lance_3fs packages, or set "
            "PYTHON_BENCH=0"
        ) from exc


def _cpu_ms() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (usage.ru_utime + usage.ru_stime) * 1000.0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True, help="threefs:///... dataset URI")
    parser.add_argument("--columns", default="id,vec", help="comma-separated projection")
    parser.add_argument("--batch-size", type=int, default=128)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--epochs", type=int, default=3)
    parser.add_argument("--out", default="/data/results/pytorch_bench.jsonl")
    parser.add_argument("--mock", action="store_true", help="use lance_3fs mock provider")
    parser.add_argument(
        "--storage-options",
        default=os.environ.get("THREEFS_STORAGE_OPTIONS", ""),
        help="optional comma-separated key=value storage options",
    )
    args = parser.parse_args()

    torch = _load_torch()
    try:
        import lance
        import lance_3fs
    except Exception as exc:
        raise SystemExit(
            "lance and lance_3fs must be importable on the client (build the "
            "lockstep wheel with maturin develop first)"
        ) from exc

    columns = [c.strip() for c in args.columns.split(",") if c.strip()]
    storage_options: dict[str, str] | None = None
    if args.storage_options:
        storage_options = {}
        for item in args.storage_options.split(","):
            if "=" in item:
                k, v = item.split("=", 1)
                storage_options[k.strip()] = v.strip()

    dataset = lance_3fs.ThreeFsBatchDataset(
        args.uri,
        columns=columns,
        storage_options=storage_options,
        _mock=args.mock,
    )
    loader_cls, loader_name = _load_stateful_loader()
    if loader_cls is None:
        loader_cls, loader_name = torch.utils.data.DataLoader, "torch.utils.data.DataLoader"

    loader_kwargs: dict[str, Any] = {
        "batch_size": args.batch_size,
        "num_workers": args.workers,
        "multiprocessing_context": "spawn",
    }
    if args.workers > 0:
        loader_kwargs["persistent_workers"] = True
        loader_kwargs["prefetch_factor"] = 2

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("a", encoding="utf-8") as fout:
        for epoch in range(1, args.epochs + 1):
            loader = loader_cls(dataset, **loader_kwargs)
            rows = 0
            batches = 0
            last_id: int | None = None
            cpu_before = _cpu_ms()
            t0 = time.perf_counter()
            for batch in loader:
                batch_size = len(batch["id"]) if isinstance(batch, dict) and "id" in batch else len(batch)
                rows += batch_size
                batches += 1
                if isinstance(batch, dict) and "id" in batch:
                    ids = batch["id"]
                    try:
                        last_id = int(ids[-1].item())
                    except Exception:
                        pass
            elapsed = time.perf_counter() - t0
            cpu_ms = _cpu_ms() - cpu_before
            record = {
                "event": "pytorch_dataloader",
                "loader": loader_name,
                "uri": args.uri,
                "epoch": epoch,
                "rows": rows,
                "batches": batches,
                "elapsed_s": elapsed,
                "rows_per_s": rows / elapsed if elapsed > 0 else None,
                "client_cpu_ms": cpu_ms,
                "batch_size": args.batch_size,
                "workers": args.workers,
                "last_id": last_id,
                "pid": os.getpid(),
            }
            print(json.dumps(record, sort_keys=True), flush=True)
            fout.write(json.dumps(record, sort_keys=True) + "\n")
            fout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

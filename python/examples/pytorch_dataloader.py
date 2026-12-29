# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

import argparse
import random
import tempfile

import pyarrow as pa

import lance
import lance_3fs


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mock", action="store_true")
    parser.add_argument("--rows", type=int, default=256)
    parser.add_argument("--batch-size", type=int, default=32)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp:
        uri = f"threefs://{tmp}/example.lance"
        ids = list(range(args.rows))
        vals = [
            f"value-{i}-" + random.Random(i).randbytes(256).hex() for i in ids
        ]
        table = pa.table({"id": pa.array(ids, type=pa.int64()), "val": vals})
        session = lance_3fs.make_threefs_session(_mock=args.mock)
        lance.write_dataset(table, uri, session=session)
        dataset = lance_3fs.ThreeFsBatchDataset(
            uri,
            columns=["id", "val"],
            total_rows=args.rows,
            _mock=args.mock,
        )
        batches = [
            list(range(i, min(i + args.batch_size, args.rows)))
            for i in range(0, args.rows, args.batch_size)
        ]
        try:
            import torch  # type: ignore
        except ImportError:
            torch = None
        if torch is not None:
            loader = torch.utils.data.DataLoader(
                dataset,
                batch_size=args.batch_size,
                num_workers=2,
                multiprocessing_context="spawn",
                persistent_workers=True,
            )
            count = sum(len(batch["id"]) for batch in loader)
            assert count == args.rows
        else:
            count = 0
            for idx in batches:
                count += len(dataset.__getitems__(idx))
            assert count == args.rows
        print(f"pytorch_dataloader smoke OK: rows={count} mock={args.mock}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

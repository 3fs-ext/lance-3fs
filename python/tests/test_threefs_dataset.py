# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

import multiprocessing
import os
import pickle
import random
import subprocess
import sys
import tempfile

import numpy as np
import pyarrow as pa
import pytest

import lance
import lance_3fs


def _make_table(rows: int) -> pa.Table:
    ids = list(range(rows))
    payloads = [
        f"payload-{i}-" + random.Random(1000 + i).randbytes(512).hex() for i in ids
    ]
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "payload": payloads,
        }
    )


def _worker_getitems(wrapper, indices):
    return wrapper.__getitems__(indices)


def test_capsule_roundtrip_and_take(tmp_path):
    uri = f"threefs://{tmp_path}/py_ds.lance"
    session = lance_3fs.make_threefs_session(_mock=True)
    table = _make_table(2000)
    lance.write_dataset(table, uri, session=session)
    ds = lance.dataset(uri, session=session)
    assert ds.count_rows() == 2000
    picked = ds.take([1, 50, 999, 1999], columns=["id"])
    ids = picked.column("id").to_pylist()
    assert ids == [1, 50, 999, 1999]
    stats = ds.io_stats_incremental()
    assert stats.read_bytes > 0
    probe = lance_3fs.probe_environment()
    assert "expected_lance_version" in probe
    assert "shm_avail_bytes" in probe
    assert "rlimit_nofile" in probe
    assert "path_on_3fs" in probe
    assert "abi_generation" in probe


def test_lockstep_version_guard(monkeypatch):
    monkeypatch.setattr(lance, "__version__", "0.0.0-mismatch")
    with pytest.raises(RuntimeError, match="Lockstep"):
        lance_3fs.make_threefs_session(_mock=True)


def test_isolated_fork_guard(tmp_path):
    script = f"""
import os, random, tempfile, pyarrow as pa, lance, lance_3fs
uri = "threefs://{tmp_path}/fork_ds.lance"
payloads = [random.Random(i).randbytes(1024).hex() for i in range(32)]
table = pa.table({{"id": list(range(32)), "payload": payloads}})
session = lance_3fs.make_threefs_session(_mock=True)
lance.write_dataset(table, uri, session=session)
ds = lance.dataset(uri, session=session)
assert ds.take([0], columns=["id"]).column("id").to_pylist() == [0]
pid = os.fork()
if pid == 0:
    try:
        ds.take([1], columns=["id"])
    except Exception as exc:
        if "multiprocessing_context='spawn'" in str(exc):
            os._exit(0)
        os._exit(12)
    os._exit(13)
_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status), status
assert os.WEXITSTATUS(status) == 0, os.WEXITSTATUS(status)
assert ds.take([2, 3], columns=["id"]).column("id").to_pylist() == [2, 3]
"""
    result = subprocess.run([sys.executable, "-c", script], check=False)
    assert result.returncode == 0


def test_pickle_and_spawn_workers(tmp_path):
    uri = f"threefs://{tmp_path}/spawn_ds.lance"
    rows = 512
    table = _make_table(rows)
    session = lance_3fs.make_threefs_session(_mock=True)
    lance.write_dataset(table, uri, session=session)
    wrapper = lance_3fs.ThreeFsBatchDataset(
        uri,
        columns=["id", "payload"],
        total_rows=rows,
        _mock=True,
    )
    restored = pickle.loads(pickle.dumps(wrapper))
    assert restored.uri == uri
    ctx = multiprocessing.get_context("spawn")
    batches = [list(range(i, min(i + 32, rows))) for i in range(0, rows, 32)]
    with ctx.Pool(processes=2) as pool:
        results = pool.starmap(_worker_getitems, [(restored, b) for b in batches])
    for batch, got in zip(batches, results):
        assert [row["id"] for row in got] == batch
    try:
        import torch  # type: ignore
    except ImportError:
        torch = None
    if torch is not None:
        loader = torch.utils.data.DataLoader(
            restored,
            batch_size=32,
            num_workers=2,
            multiprocessing_context="spawn",
            persistent_workers=True,
        )
        seen = 0
        for _ in range(2):
            for batch in loader:
                seen += len(batch["id"])
        assert seen == rows * 2


def test_vector_column_dataloader_collate(tmp_path):
    try:
        import torch  # type: ignore
    except ImportError:
        pytest.skip("torch is not installed")
    rows = 256
    dim = 16
    expected = (np.arange(rows * dim, dtype=np.float32).reshape(rows, dim) % 97)
    table = pa.table(
        {
            "id": pa.array(np.arange(rows, dtype=np.int64)),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(expected.reshape(-1), type=pa.float32()), dim
            ),
        }
    )
    uri = f"threefs://{tmp_path}/vector_ds.lance"
    session = lance_3fs.make_threefs_session(_mock=True)
    lance.write_dataset(table, uri, session=session)
    wrapper = lance_3fs.ThreeFsBatchDataset(
        uri,
        columns=["id", "vec"],
        total_rows=rows,
        _mock=True,
    )
    items = wrapper.__getitems__([0, 5])
    assert isinstance(items[0]["vec"], np.ndarray)
    assert items[0]["vec"].shape == (dim,)
    np.testing.assert_array_equal(items[0]["vec"], expected[0])
    np.testing.assert_array_equal(items[1]["vec"], expected[5])

    loader = torch.utils.data.DataLoader(
        wrapper,
        batch_size=32,
        num_workers=2,
        multiprocessing_context="spawn",
        persistent_workers=True,
    )
    seen = 0
    for batch in loader:
        assert isinstance(batch["vec"], torch.Tensor)
        assert batch["vec"].shape == (32, dim)
        np.testing.assert_array_equal(
            batch["vec"].numpy(), expected[seen : seen + 32]
        )
        seen += batch["vec"].shape[0]
    assert seen == rows

    custom_loader = torch.utils.data.DataLoader(
        wrapper,
        batch_size=32,
        collate_fn=lance_3fs.ThreeFsBatchDataset.collate_fn,
    )
    first = next(iter(custom_loader))
    assert isinstance(first["vec"], torch.Tensor)
    assert first["vec"].shape == (32, dim)
    np.testing.assert_array_equal(first["vec"].numpy(), expected[:32])

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

from __future__ import annotations

from typing import Any

import lance
from lance.lance import _StorageProvider
from ._lance_3fs import _ThreeFsProvider, expected_lance_version, probe_environment


def check_lockstep_version() -> None:
    expected = expected_lance_version()
    actual = getattr(lance, "__version__", "unknown")
    if actual != expected:
        raise RuntimeError(
            f"pylance-3fs was built against pylance=={expected}, "
            f"but running pylance=={actual}. Lockstep storage provider capsules "
            f"require matching pylance version, rustc, and lance-io features."
        )


def register_threefs(
    registry: lance.StorageRegistry | None = None,
    *,
    scheme: str = "threefs",
    _mock: bool = False,
) -> lance.StorageRegistry:
    check_lockstep_version()
    if registry is None:
        registry = lance.StorageRegistry()
    ext = _ThreeFsProvider(use_mock=_mock)
    provider = _StorageProvider.from_capsule(ext.to_lance_capsule())
    registry.register_provider(scheme, provider)
    return registry


def make_threefs_session(
    *,
    index_cache_size_bytes: int | None = None,
    metadata_cache_size_bytes: int | None = None,
    scheme: str = "threefs",
    _mock: bool = False,
) -> lance.Session:
    registry = register_threefs(scheme=scheme, _mock=_mock)
    kwargs: dict[str, Any] = {"store_registry": registry}
    if index_cache_size_bytes is not None:
        kwargs["index_cache_size_bytes"] = index_cache_size_bytes
    if metadata_cache_size_bytes is not None:
        kwargs["metadata_cache_size_bytes"] = metadata_cache_size_bytes
    return lance.Session(**kwargs)


class ThreeFsBatchDataset:
    """Pickle-safe dataset wrapper for PyTorch DataLoader(multiprocessing_context='spawn').

    Only lightweight URI / options are pickled from the main process; each spawned
    worker lazily initializes its own fork-safe USRBIO Session and LanceDataset.
    """

    def __init__(
        self,
        uri: str,
        *,
        columns: list[str] | None = None,
        total_rows: int | None = None,
        storage_options: dict[str, str] | None = None,
        index_cache_size_bytes: int | None = None,
        metadata_cache_size_bytes: int | None = None,
        _mock: bool = False,
    ) -> None:
        self.uri = uri
        self.columns = columns
        self.total_rows = total_rows
        self.storage_options = dict(storage_options) if storage_options else None
        self.index_cache_size_bytes = index_cache_size_bytes
        self.metadata_cache_size_bytes = metadata_cache_size_bytes
        self._mock = _mock
        self._ds = None

    def __getstate__(self) -> dict[str, Any]:
        state = dict(self.__dict__)
        state["_ds"] = None
        return state

    def _ensure_open(self):
        if self._ds is None:
            session = make_threefs_session(
                index_cache_size_bytes=self.index_cache_size_bytes,
                metadata_cache_size_bytes=self.metadata_cache_size_bytes,
                _mock=self._mock,
            )
            self._ds = lance.dataset(
                self.uri,
                session=session,
                storage_options=self.storage_options,
            )
        return self._ds

    def __len__(self) -> int:
        if self.total_rows is not None:
            return self.total_rows
        return self._ensure_open().count_rows()

    def __getitem__(self, index: int):
        return self.__getitems__([index])[0]

    def __getitems__(self, indices: list[int]):
        return self._ensure_open().take(indices, columns=self.columns).to_pylist()


__all__ = [
    "ThreeFsBatchDataset",
    "check_lockstep_version",
    "expected_lance_version",
    "make_threefs_session",
    "probe_environment",
    "register_threefs",
]

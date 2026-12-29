"""Construct httpx clients with optional hishel HTTP caching."""

import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path

import anysqlite
import httpx
from hishel import AsyncSqliteStorage, FilterPolicy, SyncSqliteStorage
from hishel.httpx import AsyncCacheClient, SyncCacheClient

from pybdl.config import CacheBackend


@contextmanager
def _cache_connection(backend: CacheBackend | None, path: Path | None) -> Iterator[sqlite3.Connection | None]:
    # Hishel resolves database names relative to a cache directory, even ":memory:".
    # Opening SQLite here also keeps directory creation in the async factory's worker.
    if backend == "memory":
        database = ":memory:"
    elif backend == "file" and path is not None:
        path.parent.mkdir(parents=True, exist_ok=True)
        database = str(path)
    else:
        yield None
        return

    # Hishel serializes sync access and anysqlite serializes async access.
    connection = sqlite3.connect(database, check_same_thread=False)
    try:
        yield connection
    except BaseException:
        # On successful construction ownership passes to the HTTP client's storage.
        connection.close()
        raise


def build_sync_http_client(
    *,
    cache_backend: CacheBackend | None,
    http_cache_db_path: Path | None,
    default_headers: Mapping[str, str],
    proxy: str | None,
) -> httpx.Client:
    with _cache_connection(cache_backend, http_cache_db_path) as connection:
        if connection is None:
            return httpx.Client(headers=default_headers, proxy=proxy)
        return SyncCacheClient(
            headers=default_headers,
            proxy=proxy,
            storage=SyncSqliteStorage(connection=connection),
            policy=FilterPolicy(),
        )


def build_async_http_client(
    *,
    cache_backend: CacheBackend | None,
    http_cache_db_path: Path | None,
    default_headers: Mapping[str, str],
    proxy: str | None,
) -> httpx.AsyncClient:
    with _cache_connection(cache_backend, http_cache_db_path) as connection:
        if connection is None:
            return httpx.AsyncClient(headers=default_headers, proxy=proxy)
        return AsyncCacheClient(
            headers=default_headers,
            proxy=proxy,
            storage=AsyncSqliteStorage(connection=anysqlite.Connection(connection)),
            policy=FilterPolicy(),
        )

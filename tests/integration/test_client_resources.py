"""Lifetimes of shared pools, quotas and cache connections."""

import asyncio
import threading
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
import respx

from pybdl import BDL, BDLConfig
from pybdl.api.exceptions import BDLRateLimitError
from pybdl.utils.http_cache import build_async_http_client, build_sync_http_client

pytestmark = pytest.mark.integration


def test_endpoint_borrows_pool_and_quota(
    respx_mock: respx.MockRouter, api_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = BDLConfig(cache_backend=None, quota_cache_enabled=False, custom_quotas={900: 1}, raise_on_rate_limit=True)
    factory = Mock(wraps=build_sync_http_client)
    monkeypatch.setattr("pybdl.api.client.build_sync_http_client", factory)
    respx_mock.get(f"{api_url}/version").respond(json={"version": "offline"})
    with BDL(config) as client:
        factory.assert_not_called()
        session = client.api.data.session
        close = Mock(wraps=session.close)
        monkeypatch.setattr(session, "close", close)
        assert all(api.session is session for api in vars(client.api).values())
        factory.assert_called_once()
        client.api.data.close()
        with pytest.raises(RuntimeError, match="closed"):
            client.api.data.fetch_single_result("data")
        assert client.api.version.get_version() == {"version": "offline"}
        with pytest.raises(BDLRateLimitError):
            client.api.units.fetch_single_result("units")
        close.assert_not_called()
    client.close()
    close.assert_called_once()
    assert session.is_closed


async def test_concurrent_endpoints_open_one_pool_off_loop(
    respx_mock: respx.MockRouter, api_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    main_thread = threading.get_ident()
    factory_threads = []

    def build(**kwargs: Any) -> httpx.AsyncClient:
        factory_threads.append(threading.get_ident())
        return build_async_http_client(**kwargs)

    monkeypatch.setattr("pybdl.api.client.build_async_http_client", build)
    config = BDLConfig(cache_backend=None, quota_cache_enabled=False, custom_quotas={900: 10})
    async with BDL(config) as client:
        client.close()
        assert not factory_threads
        for name in vars(client.api):
            respx_mock.get(f"{api_url}/{name}").respond(json={"name": name})
        results = await asyncio.gather(*(api.afetch_single_result(name) for name, api in vars(client.api).items()))
        assert [response["name"] for response in results] == list(vars(client.api))
        assert len(factory_threads) == 1 and main_thread not in factory_threads
        pool = client.api.units._async_client
        close = AsyncMock(wraps=pool.aclose)
        monkeypatch.setattr(pool, "aclose", close)
        await client.api.data.aclose()
        assert not pool.is_closed and client.api.version._async_client is pool
        assert await client.api.units._async_limiter.get_remaining_quota_async() == {900: 0}
        with pytest.raises(RuntimeError, match="closed"):
            await client.api.data.afetch_single_result("data")
    await client.aclose()
    close.assert_awaited_once()
    assert pool.is_closed


def test_explicit_session_is_scoped_to_one_endpoint() -> None:
    with BDL(BDLConfig(cache_backend=None, quota_cache_enabled=False)) as client:
        pool = client.api.units.session
        custom = httpx.Client()
        client.api.data.session = custom
        assert client.api.data.session is custom
        assert client.api.version.session is pool
    assert pool.is_closed and custom.is_closed


async def test_memory_cache_is_private_and_never_uses_files(
    tmp_path: Path, respx_mock: respx.MockRouter, api_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    config = BDLConfig(cache_backend="memory", quota_cache_enabled=False, custom_quotas={900: 10})
    route = respx_mock.get(f"{api_url}/version").respond(json={"value": 1})
    for _ in range(2):
        async with BDL(config) as client:
            for endpoint in (client.api.data, client.api.units):
                assert endpoint.fetch_single_result("version") == {"value": 1}
                assert await endpoint.afetch_single_result("version") == {"value": 1}
            assert client.api.units._sync_limiter.get_remaining_quota() == {900: 9}
            assert await client.api.units._async_limiter.get_remaining_quota_async() == {900: 9}
    assert route.call_count == 4  # One miss per mode and per instance.
    assert not list(tmp_path.iterdir())


async def test_async_file_cache_makes_directories_off_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter, api_url: str
) -> None:
    folder = tmp_path / "nested" / "cache"
    original = Path.mkdir
    main_thread = threading.get_ident()

    def mkdir(path: Path, mode: int = 0o777, parents: bool = False, exist_ok: bool = False) -> None:
        if path == folder:
            assert threading.get_ident() != main_thread
        original(path, mode, parents, exist_ok)

    monkeypatch.setattr(Path, "mkdir", mkdir)
    config = BDLConfig(cache_backend="file", quota_cache_file=str(folder / "quota.json"), custom_quotas={900: 10})
    route = respx_mock.get(f"{api_url}/version").respond(json={"value": 1})
    async with BDL(config) as client:
        assert not folder.exists()
        await client.api.version.aget_version()
        await client.api.version.aget_version()
        assert await client.api.data._async_limiter.get_remaining_quota_async() == {900: 9}
    assert route.call_count == 1
    assert (folder / "http_cache.db").exists() and (folder / "quota.json").exists()


async def test_cancelled_first_request_does_not_orphan_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finish = threading.Event()
    pools = []

    def delayed_build(**kwargs: Any) -> httpx.AsyncClient:
        loop.call_soon_threadsafe(started.set)
        assert finish.wait(5)
        pool = build_async_http_client(**kwargs)
        pools.append(pool)
        return pool

    monkeypatch.setattr("pybdl.api.client.build_async_http_client", delayed_build)
    client = BDL(BDLConfig(cache_backend=None, quota_cache_enabled=False))
    request = asyncio.create_task(client.api.version.aget_version())
    try:
        await asyncio.wait_for(started.wait(), 5)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        closing = asyncio.create_task(client.aclose())
        await asyncio.sleep(0)
    finally:
        finish.set()
    await closing
    assert len(pools) == 1 and pools[0].is_closed

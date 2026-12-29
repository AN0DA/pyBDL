"""Disk access, lock ownership and cancellation of asynchronous quota reservations."""

import asyncio
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from pybdl.utils.rate_limiter import AsyncRateLimiter, PersistentQuotaCache

pytestmark = pytest.mark.unit


async def test_file_operations_never_take_locks_on_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache = PersistentQuotaCache(cache_file=tmp_path / "usage.json")
    main_thread = threading.get_ident()
    original = cache._interprocess_lock
    threads = []

    @contextmanager
    def check_worker() -> Iterator[None]:
        threads.append(threading.get_ident())
        with original():
            yield

    monkeypatch.setattr(cache, "_interprocess_lock", check_worker)
    limiter = AsyncRateLimiter({900: 1}, False, cache)
    reservation = await limiter.acquire()
    assert await limiter.get_remaining_quota_async() == {900: 0}
    assert await limiter.seconds_until_available() > 0
    await limiter.release(reservation)
    assert await limiter.get_remaining_quota_async() == {900: 1}
    await limiter.acquire()
    await limiter.reset_async()
    assert await limiter.get_remaining_quota_async() == {900: 1}
    assert len(threads) >= 8 and main_thread not in threads


@pytest.mark.parametrize("cache", [None, PersistentQuotaCache(enabled=False)])
async def test_memory_quota_never_dispatches_a_worker(
    cache: PersistentQuotaCache | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker = Mock(side_effect=AssertionError("unexpected worker"))
    monkeypatch.setattr(asyncio, "to_thread", worker)
    limiter = AsyncRateLimiter({900: 2}, False, cache)
    reservation = await limiter.acquire()
    assert await limiter.get_remaining_quota_async() == {900: 1}
    assert await limiter.seconds_until_available() == 0
    await limiter.release(reservation)
    await limiter.reset_async()
    worker.assert_not_called()


async def test_cancel_during_reservation_refunds_before_unlock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache = PersistentQuotaCache(cache_file=tmp_path / "usage.json")
    limiter = AsyncRateLimiter({900: 1}, False, cache)
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    refunding = asyncio.Event()
    resume = threading.Event()
    finish = threading.Event()
    original = cache._save_unlocked

    def slow_write() -> None:
        if not resume.is_set():
            loop.call_soon_threadsafe(started.set)
            assert resume.wait(5)
        else:
            loop.call_soon_threadsafe(refunding.set)
            assert finish.wait(5)
        original()

    monkeypatch.setattr(cache, "_save_unlocked", slow_write)
    task = asyncio.create_task(limiter.acquire())
    try:
        await asyncio.wait_for(started.wait(), 5)
        task.cancel()
        remaining = asyncio.create_task(limiter.get_remaining_quota_async())
        resume.set()
        await asyncio.wait_for(refunding.wait(), 5)
        task.cancel()
        await asyncio.sleep(0)
        assert limiter.lock.locked()
        assert not remaining.done()
    finally:
        resume.set()
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await remaining == {900: 1}
    assert cache.get("anon_900") == []

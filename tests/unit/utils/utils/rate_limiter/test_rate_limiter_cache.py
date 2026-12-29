"""Tests for PersistentQuotaCache functionality."""

import multiprocessing
import time
from typing import Any

import pytest

from pybdl.utils import rate_limiter


class DummyCache(rate_limiter.PersistentQuotaCache):
    def __init__(self) -> None:
        super().__init__(enabled=True)  # Set enabled=True so _save is called
        self._data = {}
        self.saved = False

    def _load(self) -> None:
        """Keep in-memory test state; do not reload from the default cache file."""

    def _save(self) -> None:
        self.saved = True

    def _save_unlocked(self) -> None:
        self.saved = True


@pytest.mark.unit
def test_persistent_quota_cache_get_set(tmp_path: Any) -> None:
    """Test basic cache get/set operations."""
    cache_file = tmp_path / "quota_cache.json"
    cache = rate_limiter.PersistentQuotaCache(enabled=True)
    cache.cache_file = cache_file
    cache.set("foo", [1, 2, 3])
    assert cache.get("foo") == [1, 2, 3]
    # Test persistence
    cache2 = rate_limiter.PersistentQuotaCache(enabled=True)
    cache2.cache_file = cache_file
    cache2._load()
    assert cache2.get("foo") == [1, 2, 3]


@pytest.mark.unit
def test_persistent_quota_cache_disabled() -> None:
    """Test cache behavior when disabled."""
    cache = rate_limiter.PersistentQuotaCache(enabled=False)
    cache.set("foo", [1, 2, 3])
    assert cache.get("foo") == []


@pytest.mark.unit
def test_rate_limiter_cache(tmp_path: Any) -> None:
    """Test that rate limiter saves to cache."""
    from pybdl.utils.rate_limiter import BDLRateLimitError

    quotas: dict[int, int | tuple[Any, ...]] = {1: 2}
    cache = DummyCache()
    rl = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)
    rl.acquire()
    rl.acquire()
    with pytest.raises(BDLRateLimitError):
        rl.acquire()  # Triggers save
    assert cache.saved


@pytest.mark.unit
def test_async_rate_limiter_cache(tmp_path: Any) -> None:
    """Test that async rate limiter saves to cache."""
    import asyncio

    from pybdl.utils.rate_limiter import BDLRateLimitError

    quotas: dict[int, int | tuple[Any, ...]] = {1: 2}
    cache = DummyCache()
    arl = rate_limiter.AsyncRateLimiter(quotas, is_registered=False, cache=cache)

    async def run() -> None:
        await arl.acquire()
        await arl.acquire()
        with pytest.raises(BDLRateLimitError):
            await arl.acquire()  # Triggers save
        assert cache.saved

    asyncio.run(run())


@pytest.mark.unit
def test_cache_persistence_across_instances(tmp_path: Any) -> None:
    """Test that quota state persists across different limiter instances."""
    cache_file = tmp_path / "persist_cache.json"
    cache = rate_limiter.PersistentQuotaCache(enabled=True)
    cache.cache_file = cache_file

    quotas: dict[int, int | tuple[Any, ...]] = {1: 5}

    # First instance - make 3 calls
    rl1 = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)
    rl1.acquire()
    rl1.acquire()
    rl1.acquire()

    # Create second instance - should see the 3 calls from cache
    rl2 = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)
    # Should only be able to make 2 more calls
    rl2.acquire()
    rl2.acquire()
    from pybdl.utils.rate_limiter import BDLRateLimitError

    with pytest.raises(BDLRateLimitError):
        rl2.acquire()


@pytest.mark.unit
def test_cache_disabled_behavior() -> None:
    """Test rate limiter behavior when cache is disabled."""
    quotas: dict[int, int | tuple[Any, ...]] = {1: 3}
    cache = rate_limiter.PersistentQuotaCache(enabled=False)
    rl = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)

    # Should work normally
    rl.acquire()
    rl.acquire()
    rl.acquire()
    from pybdl.utils.rate_limiter import BDLRateLimitError

    with pytest.raises(BDLRateLimitError):
        rl.acquire()

    # But cache should not be used
    rl2 = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)
    # Should be able to make 3 calls again (cache not shared)
    rl2.acquire()
    rl2.acquire()
    rl2.acquire()


@pytest.mark.unit
def test_cache_atomic_write(tmp_path: Any) -> None:
    """Test that cache writes are atomic (temp file + rename)."""
    cache_file = tmp_path / "atomic_cache.json"
    cache = rate_limiter.PersistentQuotaCache(enabled=True)
    cache.cache_file = cache_file

    quotas: dict[int, int | tuple[Any, ...]] = {1: 5}
    rl = rate_limiter.RateLimiter(quotas, is_registered=False, cache=cache)

    # Make calls to trigger saves
    for _ in range(3):
        rl.acquire()

    # Verify cache file exists and temp file doesn't
    assert cache_file.exists()
    temp_file = cache_file.with_suffix(".tmp")
    assert not temp_file.exists(), "Temp file should be cleaned up after atomic write"


def _cross_process_acquire(cache_file: str) -> None:
    cache = rate_limiter.PersistentQuotaCache(enabled=True, cache_file=cache_file)
    rate_limiter.RateLimiter({1: 3}, is_registered=False, cache=cache).acquire()


@pytest.mark.unit
def test_cross_process_quota_records_are_shared(tmp_path: Any) -> None:
    """Parallel processes must share quota state through the cache file."""
    cache_file = tmp_path / "cross_process_quota.json"
    processes = [multiprocessing.Process(target=_cross_process_acquire, args=(str(cache_file),)) for _ in range(3)]
    for process in processes:
        process.start()
    for process in processes:
        process.join()
        assert process.exitcode == 0

    shared_cache = rate_limiter.PersistentQuotaCache(enabled=True, cache_file=cache_file)
    rl = rate_limiter.RateLimiter({1: 3}, is_registered=False, cache=shared_cache)
    with pytest.raises(rate_limiter.BDLRateLimitError):
        rl.acquire()


@pytest.mark.unit
def test_clean_list_uses_fresh_time_after_lock(tmp_path: Any) -> None:
    """Live cleanup must not drop entries that look future relative to stale pre-lock time."""
    cache_file = tmp_path / "quota_cache.json"
    cache = rate_limiter.PersistentQuotaCache(enabled=True, cache_file=cache_file)
    key = "anon_1"
    fresh_now = time.time()
    cache._data[key] = [fresh_now - 0.01]

    with cache._interprocess_lock():
        cleaned = cache._clean_list(key, period=1)

    assert cleaned == [fresh_now - 0.01]


@pytest.mark.unit
def test_rate_limiter_release_refunds_quota() -> None:
    quotas: dict[int, int | tuple[Any, ...]] = {1: 2}
    rl = rate_limiter.RateLimiter(quotas, is_registered=False)

    reservation = rl.acquire()
    assert rl.get_remaining_quota()[1] == 1

    rl.release(reservation)
    assert rl.get_remaining_quota()[1] == 2


@pytest.mark.unit
def test_async_rate_limiter_release_refunds_quota() -> None:
    quotas: dict[int, int | tuple[Any, ...]] = {1: 2}
    arl = rate_limiter.AsyncRateLimiter(quotas, is_registered=False)

    async def run() -> None:
        reservation = await arl.acquire()
        assert (await arl.get_remaining_quota_async())[1] == 1
        await arl.release(reservation)
        assert (await arl.get_remaining_quota_async())[1] == 2

    import asyncio

    asyncio.run(run())


@pytest.mark.unit
def test_quota_operations_read_the_file_once_for_all_periods(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import Mock

    cache = rate_limiter.PersistentQuotaCache(cache_file=tmp_path / "quotas.json")
    cache.set("anon_60", [])
    load = Mock(wraps=cache._load)
    monkeypatch.setattr(cache, "_load", load)
    limiter = rate_limiter.RateLimiter({60: 3, 900: 10, 43200: 20, 604800: 30}, False, cache)
    load.assert_not_called()
    limiter.acquire()
    load.assert_called_once()
    load.reset_mock()
    assert limiter.get_remaining_quota() == {60: 2, 900: 9, 43200: 19, 604800: 29}
    load.assert_called_once()
    load.reset_mock()
    limiter.reset()
    load.assert_called_once()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_external_refunds_and_equal_timestamps_are_visible(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "shared.json"
    first = rate_limiter.RateLimiter({60: 2}, False, rate_limiter.PersistentQuotaCache(cache_file=path))
    second = rate_limiter.AsyncRateLimiter({60: 2}, False, rate_limiter.PersistentQuotaCache(cache_file=path))
    monkeypatch.setattr(time, "time", lambda: 1000.0)

    one = first.acquire()
    two = await second.acquire()
    assert one == two == 1000.0
    assert first.get_remaining_quota() == {60: 0}
    assert await second.get_remaining_quota_async() == {60: 0}
    with pytest.raises(rate_limiter.BDLRateLimitError):
        first.acquire()
    await second.release(two)
    assert first.get_remaining_quota() == {60: 1}
    first.release(one)
    assert await second.get_remaining_quota_async() == {60: 2}


@pytest.mark.unit
def test_failed_reservation_uses_full_snapshot_and_correct_expiry(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = rate_limiter.PersistentQuotaCache(cache_file=tmp_path / "quotas.json")
    monkeypatch.setattr(time, "time", lambda: 1000.0)
    cache.set("anon_60", [945.0, 960.0, 995.0])
    cache.set("anon_900", [500.0])
    limiter = rate_limiter.RateLimiter({60: 2, 900: 3}, False, cache)
    with pytest.raises(rate_limiter.BDLRateLimitError) as error:
        limiter.acquire()
    assert error.value.retry_after == pytest.approx(20.05)
    assert cache.get("anon_900") == [500.0]
    assert limiter.get_remaining_quota() == {60: 0, 900: 2}


@pytest.mark.unit
@pytest.mark.parametrize("contents", ["not-json", "[]", '{"anon_60": 1}', '{"anon_60": [0, "bad", 2000]}'])
def test_invalid_cache_entries_do_not_block_reservations(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch, contents: str
) -> None:
    cache_file = tmp_path / "invalid.json"
    cache_file.write_text(contents, encoding="utf-8")
    monkeypatch.setattr(time, "time", lambda: 1000.0)
    cache = rate_limiter.PersistentQuotaCache(cache_file=cache_file)
    limiter = rate_limiter.RateLimiter({60: 1}, False, cache)
    assert limiter.acquire() == 1000.0
    assert cache.get("anon_60") == [1000.0]

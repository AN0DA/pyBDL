"""Asynchronous rate limiter."""

import asyncio
from typing import Any, Literal

from pybdl.utils.rate_limiter._base import RateLimiterBase
from pybdl.utils.rate_limiter._cache import PersistentQuotaCache


class AsyncRateLimiter(RateLimiterBase):
    """Asyncio-compatible rate limiter for API requests."""

    def __init__(
        self,
        quotas: dict[int, int | tuple[int, int]],
        is_registered: bool,
        cache: PersistentQuotaCache | None = None,
        max_delay: float | None = None,
        raise_on_limit: bool = True,
        buffer_seconds: float = 0.05,
    ) -> None:
        super().__init__(
            quotas=quotas,
            is_registered=is_registered,
            cache=cache,
            max_delay=max_delay,
            raise_on_limit=raise_on_limit,
            buffer_seconds=buffer_seconds,
        )
        self.lock = asyncio.Lock()

    async def acquire(self) -> float | None:
        if not self.quotas:
            return None

        while True:
            async with self.lock:
                recorded, sleep_time = self._try_acquire()
            if recorded is not None:
                return recorded
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

    async def release(self, recorded_at: float | None) -> None:
        if recorded_at is None:
            return
        async with self.lock:
            self._remove_timestamp(recorded_at)

    def get_remaining_quota(self) -> dict[int, int]:
        """Return a snapshot without mutating state or awaiting a lock."""
        if self.cache and self.cache.enabled:
            snapshot = self.cache.read_periods(self._cache_period_configs(), buffer_seconds=self.buffer_seconds)
            return {
                period: max(0, self._get_limit(period) - len(snapshot[f"{self.cache_key}_{period}"]))
                for period in self.quotas
            }

        now = self._now()
        return {
            period: max(
                0,
                self._get_limit(period) - sum(value > now - period for value in self.calls[period]),
            )
            for period in self.quotas
        }

    async def get_remaining_quota_async(self) -> dict[int, int]:
        async with self.lock:
            self._sync_from_cache()
            return self._get_remaining(self._now())

    async def seconds_until_available(self) -> float:
        async with self.lock:
            self._sync_from_cache()
            return self._seconds_until_available_at(self._now())

    def reset(self) -> None:
        """Synchronous convenience helper for non-concurrent contexts."""
        self._reset_all()

    async def reset_async(self) -> None:
        async with self.lock:
            self._reset_all()

    async def __aenter__(self) -> "AsyncRateLimiter":
        await self.acquire()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        return False

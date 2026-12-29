"""Asynchronous rate limiter."""

import asyncio
from collections.abc import Callable
from typing import Any, Literal, TypeVar

from pybdl.utils.rate_limiter._base import RateLimiterBase
from pybdl.utils.rate_limiter._cache import PersistentQuotaCache

T = TypeVar("T")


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

    @staticmethod
    async def _finish_io(operation: Callable[[], T]) -> tuple[T, asyncio.CancelledError | None]:
        # Cancelling to_thread cannot stop a running worker. Defer cancellation
        # until it finishes so no other task can mutate the same quota state.
        worker = asyncio.create_task(asyncio.to_thread(operation))
        cancelled = None
        while True:
            try:
                return await asyncio.shield(worker), cancelled
            except asyncio.CancelledError as exc:
                if worker.cancelled():
                    raise
                cancelled = exc
            except Exception as exc:
                if cancelled is not None:
                    raise cancelled from exc
                raise

    async def _run_locked(self, operation: Callable[[], T], *, rollback: Callable[[T], None] | None = None) -> T:
        """Serialize state updates, keeping file locks and JSON I/O off the event loop."""
        async with self.lock:
            if not self.cache or not self.cache.enabled:
                return operation()

            result, cancelled = await self._finish_io(operation)
            if cancelled is not None:
                if rollback is not None:
                    await self._finish_io(lambda: rollback(result))
                raise cancelled
            return result

    def _refund_cancelled(self, result: tuple[float | None, float]) -> None:
        recorded, _ = result
        if recorded is not None:
            self._remove_timestamp(recorded)

    async def acquire(self) -> float | None:
        if not self.quotas:
            return None

        while True:
            recorded, sleep_time = await self._run_locked(self._try_acquire, rollback=self._refund_cancelled)
            if recorded is not None:
                return recorded
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

    async def release(self, recorded_at: float | None) -> None:
        if recorded_at is None:
            return
        await self._run_locked(lambda: self._remove_timestamp(recorded_at))

    def get_remaining_quota(self) -> dict[int, int]:
        """Synchronous snapshot. Use get_remaining_quota_async for file caches in async code."""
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
        def remaining() -> dict[int, int]:
            self._sync_from_cache()
            return self._get_remaining(self._now())

        return await self._run_locked(remaining)

    async def seconds_until_available(self) -> float:
        def delay() -> float:
            self._sync_from_cache()
            return self._seconds_until_available_at(self._now())

        return await self._run_locked(delay)

    def reset(self) -> None:
        """Synchronous convenience helper for non-concurrent contexts."""
        self._reset_all()

    async def reset_async(self) -> None:
        await self._run_locked(self._reset_all)

    async def __aenter__(self) -> "AsyncRateLimiter":
        await self.acquire()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        return False

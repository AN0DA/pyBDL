"""Shared business logic for sync and async rate limiters."""

import time
from collections import deque
from typing import Any

from pybdl.api.exceptions import BDLRateLimitDelayError, BDLRateLimitError
from pybdl.utils.rate_limiter._cache import PersistentQuotaCache


class RateLimiterBase:
    """Shared quota bookkeeping and cache interaction."""

    def __init__(
        self,
        quotas: dict[int, int | tuple[int, int]],
        is_registered: bool,
        cache: PersistentQuotaCache | None = None,
        max_delay: float | None = None,
        raise_on_limit: bool = True,
        buffer_seconds: float = 0.05,
    ) -> None:
        self.quotas = quotas
        self.is_registered = is_registered
        self.calls: dict[int, deque[float]] = {period: deque() for period in quotas}
        self.cache = cache
        self.cache_key = "reg" if is_registered else "anon"
        self.max_delay = max_delay
        self.raise_on_limit = raise_on_limit
        self.buffer_seconds = buffer_seconds

    def _now(self) -> float:
        """Return a clock comparable across processes when using persistent cache."""
        if self.cache and self.cache.enabled:
            return time.time()
        return time.monotonic()

    def _get_limit(self, period: int) -> int:
        limit_value = self.quotas[period]
        if isinstance(limit_value, tuple):
            return limit_value[1] if self.is_registered else limit_value[0]
        return limit_value

    def _apply_snapshot(self, snapshot: dict[str, list[float]]) -> None:
        # The file includes releases by other clients. A set union would restore
        # refunded slots and collapse distinct calls made at the same timestamp.
        self.calls = {period: deque(snapshot[f"{self.cache_key}_{period}"]) for period in self.quotas}

    def _sync_from_cache(self) -> None:
        if self.cache and self.cache.enabled:
            self._apply_snapshot(
                self.cache.read_periods(self._cache_period_configs(), buffer_seconds=self.buffer_seconds)
            )

    def _save_to_cache(self) -> None:
        if self.cache and self.cache.enabled:
            self.cache.set_many({f"{self.cache_key}_{period}": list(q) for period, q in self.calls.items()})

    def _cleanup_expired(self, now: float) -> None:
        for period, q in self.calls.items():
            while q and q[0] <= now - period:
                q.popleft()

    def _compute_wait(self, now: float) -> float:
        max_wait = 0.0
        for period, q in self.calls.items():
            limit = self._get_limit(period)
            if len(q) >= limit:
                # Another process may have a higher limit for the same window.
                max_wait = max(max_wait, period - (now - q[-limit]))
        return max_wait

    def _seconds_until_available_at(self, now: float) -> float:
        """Seconds until a quota slot is available (0 if immediate). Includes buffer_seconds."""
        self._cleanup_expired(now)
        wait = self._compute_wait(now)
        return (wait + self.buffer_seconds) if wait > 0 else 0.0

    def _check_wait_and_raise(self, raw_wait: float) -> float:
        if raw_wait <= 0:
            return 0.0

        wait_time = raw_wait + self.buffer_seconds
        if self.raise_on_limit:
            raise BDLRateLimitError(
                retry_after=wait_time,
                limit_info=self._get_limit_info(),
            )
        if self.max_delay is not None and wait_time > self.max_delay:
            raise BDLRateLimitDelayError(
                actual_delay=wait_time,
                max_delay=self.max_delay,
                limit_info=self._get_limit_info(),
            )
        return wait_time

    def _cache_period_configs(self) -> list[tuple[str, int, int]]:
        return [(f"{self.cache_key}_{period}", self._get_limit(period), period) for period in self.quotas]

    def _cache_keys(self) -> list[str]:
        return [f"{self.cache_key}_{period}" for period in self.quotas]

    def _try_acquire(self) -> tuple[float | None, float]:
        """Return a reservation or the time to wait. The caller holds its local lock."""
        if self.cache and self.cache.enabled:
            recorded, snapshot = self.cache.reserve(self._cache_period_configs(), buffer_seconds=self.buffer_seconds)
            self._apply_snapshot(snapshot)
            if recorded is not None:
                return recorded, 0.0
            return None, self._check_wait_and_raise(self._compute_wait(self._now()))

        now = self._now()
        self._cleanup_expired(now)
        wait = self._compute_wait(now)
        if wait > 0:
            return None, self._check_wait_and_raise(wait)
        for q in self.calls.values():
            q.append(now)
        return now, 0.0

    def _remove_timestamp(self, recorded_at: float) -> None:
        for q in self.calls.values():
            if q and q[-1] == recorded_at:
                q.pop()
            elif recorded_at in q:
                q.remove(recorded_at)
        if self.cache and self.cache.enabled:
            self.cache.remove_from_all_periods(self._cache_keys(), recorded_at)

    def _get_remaining(self, now: float) -> dict[int, int]:
        self._cleanup_expired(now)
        return {period: max(0, self._get_limit(period) - len(self.calls[period])) for period in self.quotas}

    def _reset_all(self) -> None:
        for period in self.quotas:
            self.calls[period].clear()
        self._save_to_cache()

    def _get_limit_info(self) -> dict[str, Any]:
        return {
            "quotas": [
                {
                    "period": period,
                    "limit": self._get_limit(period),
                    "current": len(self.calls[period]),
                }
                for period in self.quotas
            ],
            "is_registered": self.is_registered,
        }

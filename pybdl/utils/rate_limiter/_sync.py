"""Synchronous rate limiter."""

import threading
import time
from typing import Any, Literal

from pybdl.utils.rate_limiter._base import RateLimiterBase
from pybdl.utils.rate_limiter._cache import PersistentQuotaCache


class RateLimiter(RateLimiterBase):
    """Thread-safe synchronous rate limiter for API requests."""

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
        self.lock = threading.Lock()

    def acquire(self) -> float | None:
        if not self.quotas:
            return None

        while True:
            with self.lock:
                recorded, sleep_time = self._try_acquire()
            if recorded is not None:
                return recorded
            if sleep_time > 0:
                time.sleep(sleep_time)

    def release(self, recorded_at: float | None) -> None:
        if recorded_at is None:
            return
        with self.lock:
            self._remove_timestamp(recorded_at)

    def get_remaining_quota(self) -> dict[int, int]:
        with self.lock:
            self._sync_from_cache()
            return self._get_remaining(self._now())

    def seconds_until_available(self) -> float:
        with self.lock:
            self._sync_from_cache()
            return self._seconds_until_available_at(self._now())

    def reset(self) -> None:
        with self.lock:
            self._reset_all()

    def __enter__(self) -> "RateLimiter":
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        return False

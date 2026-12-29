"""Persistent cache for rate limiter quota usage."""

from __future__ import annotations

import contextlib
import json
import sys
import threading
import time
from collections.abc import Generator, Mapping, Sequence
from pathlib import Path
from typing import Any

from pybdl.utils.cache import resolve_cache_file_path


class PersistentQuotaCache:
    """Thread-safe persistent storage for rate limiter timestamps."""

    def __init__(
        self,
        enabled: bool = True,
        *,
        cache_file: str | Path | None = None,
        use_global_cache: bool = False,
    ) -> None:
        self.enabled = enabled
        self.cache_file = Path(
            resolve_cache_file_path(
                "quota_cache.json",
                use_global_cache=use_global_cache,
                custom_file=str(cache_file) if cache_file is not None else None,
            )
        )
        self._thread_lock = threading.Lock()
        self._data: dict[str, Any] = {}

    def _cache_path(self) -> Path:
        return Path(self.cache_file)

    def _lock_path(self) -> Path:
        return self._cache_path().with_suffix(".lock")

    def _ensure_cache_dir(self) -> None:
        self._cache_path().parent.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def filter_valid_timestamps(
        timestamps: Sequence[float],
        now: float,
        period: int,
        *,
        buffer_seconds: float = 0.05,
    ) -> list[float]:
        """Keep only timestamps that belong to the active quota window."""
        cutoff = now - period
        upper_bound = now + buffer_seconds
        return sorted(
            float(value) for value in timestamps if isinstance(value, int | float) and cutoff < value <= upper_bound
        )

    @contextlib.contextmanager
    def _interprocess_lock(self) -> Generator[None]:
        if not self.enabled:
            yield
            return

        self._ensure_cache_dir()
        with self._lock_path().open("a+", encoding="utf-8") as lock_handle:
            if sys.platform == "win32":
                import msvcrt

                lock_handle.seek(0)
                msvcrt.locking(lock_handle.fileno(), msvcrt.LK_LOCK, 1)
                try:
                    with self._thread_lock:
                        if self._cache_path().exists():
                            self._load()
                        yield
                finally:
                    lock_handle.seek(0)
                    msvcrt.locking(lock_handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
                try:
                    with self._thread_lock:
                        if self._cache_path().exists():
                            self._load()
                        yield
                finally:
                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)

    def _load(self) -> None:
        try:
            cache_path = self._cache_path()
            if cache_path.exists():
                with cache_path.open(encoding="utf-8") as handle:
                    data = json.load(handle)
                self._data = data if isinstance(data, dict) else {}
        except (ValueError, OSError):
            self._data = {}

    @staticmethod
    def _period_from_key(key: str) -> int | None:
        suffix = key.rsplit("_", 1)[-1]
        return int(suffix) if suffix.isdigit() else None

    def _save_unlocked(self) -> None:
        if not self.enabled:
            return

        try:
            cache_path = self._cache_path()
            temp_file = cache_path.with_suffix(".tmp")
            with temp_file.open("w", encoding="utf-8") as handle:
                json.dump(self._data, handle)
            temp_file.replace(cache_path)
        except OSError:
            pass

    def _save(self) -> None:
        with self._interprocess_lock():
            self._save_unlocked()

    def get(self, key: str) -> Any:
        if not self.enabled:
            return []
        with self._interprocess_lock():
            value = self._data.get(key, [])
            return list(value) if isinstance(value, list) else value

    def get_valid_timestamps(
        self,
        key: str,
        now: float,
        period: int,
        *,
        buffer_seconds: float = 0.05,
    ) -> list[float]:
        if not self.enabled:
            return []
        with self._interprocess_lock():
            raw = self._data.get(key, [])
            if not isinstance(raw, list):
                return []
            return self.filter_valid_timestamps(raw, now, period, buffer_seconds=buffer_seconds)

    def set(self, key: str, value: Any) -> None:
        self.set_many({key: value})

    def set_many(self, values: Mapping[str, Any]) -> None:
        """Replace all requested periods in one transaction, including during reset."""
        if not self.enabled:
            return
        with self._interprocess_lock():
            self._data.update(values)
            self._save_unlocked()

    def _clean_list(
        self,
        key: str,
        *,
        period: int | None = None,
        cleanup_older_than: float | None = None,
    ) -> list[float]:
        """Return cleaned timestamps for live mutations under the interprocess lock."""
        current = list(self._data.get(key, []))
        effective_period = period if period is not None else self._period_from_key(key)

        if cleanup_older_than is not None:
            cutoff = cleanup_older_than
        elif effective_period is not None:
            cutoff = time.time() - effective_period
        else:
            return [float(value) for value in current if isinstance(value, int | float)]

        return sorted(float(value) for value in current if isinstance(value, int | float) and value > cutoff)

    def try_append_if_under_limit(
        self,
        key: str,
        value: float,
        max_length: int,
        cleanup_older_than: float | None = None,
    ) -> bool:
        if not self.enabled:
            return True
        with self._interprocess_lock():
            current = self._clean_list(key, cleanup_older_than=cleanup_older_than)
            if len(current) >= max_length:
                return False
            current.append(value)
            self._data[key] = current
            self._save_unlocked()
            return True

    def _valid_periods_unlocked(
        self, periods: Sequence[tuple[str, int, int]], now: float, buffer_seconds: float
    ) -> dict[str, list[float]]:
        snapshot = {}
        for key, _, period in periods:
            raw = self._data.get(key)
            snapshot[key] = (
                self.filter_valid_timestamps(raw, now, period, buffer_seconds=buffer_seconds)
                if isinstance(raw, list)
                else []
            )
        return snapshot

    def read_periods(
        self, periods: Sequence[tuple[str, int, int]], *, buffer_seconds: float = 0.05
    ) -> dict[str, list[float]]:
        """Read all quota windows from a single revision of the cache file."""
        if not self.enabled:
            return {key: [] for key, _, _ in periods}
        with self._interprocess_lock():
            return self._valid_periods_unlocked(periods, time.time(), buffer_seconds)

    def reserve(
        self,
        periods: Sequence[tuple[str, int, int]],
        *,
        buffer_seconds: float = 0.05,
        value: float | None = None,
    ) -> tuple[float | None, dict[str, list[float]]]:
        """Return the reservation (None if full) and the windows used for that decision."""
        if not self.enabled:
            timestamp = time.time() if value is None else value
            return timestamp, {key: [] for key, _, _ in periods}
        with self._interprocess_lock():
            # A competing worker may have recorded requests while we waited for the lock.
            now = time.time()
            snapshot = self._valid_periods_unlocked(periods, now, buffer_seconds)
            if any(len(snapshot[key]) >= limit for key, limit, _ in periods):
                return None, snapshot

            timestamp = now if value is None else value
            for key, timestamps in snapshot.items():
                timestamps.append(timestamp)
                self._data[key] = timestamps.copy()
            self._save_unlocked()
            return timestamp, snapshot

    def try_record_all_periods(
        self,
        periods_config: Sequence[tuple[str, int, int]],
        value: float,
    ) -> bool:
        """Atomically record one timestamp for every tracked period."""
        if not self.enabled:
            return True
        recorded, _ = self.reserve(periods_config, value=value)
        return recorded is not None

    def remove_last_if_matches(self, key: str, value: float) -> bool:
        return self.remove_from_all_periods([key], value)

    def remove_from_all_periods(self, keys: Sequence[str], value: float) -> bool:
        """Atomically remove a timestamp from all tracked periods."""
        if not self.enabled:
            return False

        changed = False
        with self._interprocess_lock():
            for key in keys:
                current = list(self._data.get(key, []))
                for index in range(len(current) - 1, -1, -1):
                    if current[index] == value:
                        del current[index]
                        self._data[key] = current
                        changed = True
                        break

            if changed:
                self._save_unlocked()
            return changed

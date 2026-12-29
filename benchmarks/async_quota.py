"""Measure event-loop lag during real quota writes with an optional simulated storage delay."""

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from statistics import median, quantiles
from tempfile import TemporaryDirectory

from pybdl.utils.rate_limiter import AsyncRateLimiter, PersistentQuotaCache


class _DelayedCache(PersistentQuotaCache):
    def __init__(self, path: Path, delay_ms: float) -> None:
        super().__init__(cache_file=path)
        self.delay = delay_ms / 1000

    def _save_unlocked(self) -> None:
        if self.delay:
            time.sleep(self.delay)
        super()._save_unlocked()


async def sample(path: Path, delay_ms: float, requests: int = 20) -> dict[str, float]:
    limiter = AsyncRateLimiter({900: requests}, False, _DelayedCache(path, delay_ms))
    latencies = []
    lags = []
    done = asyncio.Event()
    loop = asyncio.get_running_loop()

    async def heartbeat() -> None:
        while not done.is_set():
            expected = loop.time() + 0.001
            await asyncio.sleep(0.001)
            lags.append(max(0.0, loop.time() - expected) * 1000)

    async def reserve() -> None:
        await limiter.acquire()
        latencies.append((loop.time() - started) * 1000)

    monitor = asyncio.create_task(heartbeat())
    try:
        started = loop.time()
        await asyncio.gather(*(reserve() for _ in range(requests)))
        elapsed = (loop.time() - started) * 1000
    finally:
        done.set()
        await monitor
    if await limiter.get_remaining_quota_async() != {900: 0}:
        raise RuntimeError("Expected one persistent reservation per task")
    return {
        "max_loop_lag_ms": max(lags),
        "p95_acquire_ms": quantiles(latencies, n=100, method="inclusive")[94],
        "total_ms": elapsed,
    }


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delay-ms", type=float, default=5.0)
    parser.add_argument("--repeat", type=int, default=9)
    args = parser.parse_args()
    if args.delay_ms < 0 or args.repeat < 1:
        parser.error("Use a nonnegative delay and a positive repeat count")
    with TemporaryDirectory() as tmp:
        await sample(Path(tmp) / "warmup.json", args.delay_ms)
        runs = [await sample(Path(tmp) / f"{i}.json", args.delay_ms) for i in range(args.repeat)]
    medians = {key: median(run[key] for run in runs) for key in runs[0]}
    sys.stdout.write(json.dumps({"delay_ms": args.delay_ms, "medians": medians, "samples": runs}, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

"""Reproducible offline benchmarks. Run from an editable checkout with the dev dependencies."""

import argparse
import gc
import json
import platform
import sys
import time
import tracemalloc
from collections.abc import Callable
from importlib.metadata import version
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any

import httpx
import pandas as pd
import respx

from pybdl import BDL, BDLConfig
from pybdl.access.base import BaseAccess
from pybdl.access.data import DataAccess
from pybdl.access.enrichment import UNITS_SPEC, _merge_enrichment
from pybdl.api.client import BaseAPIClient
from pybdl.config import BDL_API_BASE_URL, QuotaMap
from pybdl.utils.rate_limiter import PersistentQuotaCache, RateLimiter


class _Pages(BaseAPIClient):
    """Generate fresh pages on demand without retaining transport history."""

    requests = 0

    def _request_sync_url(self, url: str, **kwargs: Any) -> dict[str, Any]:
        page = self.requests
        expected = f"{BDL_API_BASE_URL}/units" + (f"?page={page}" if page else "")
        if url != expected or page >= 100:
            raise RuntimeError(f"Unexpected pagination URL {url}")
        self.requests += 1
        start = page * 100
        return {
            "results": [{"id": i, "name": f"Unit {i}"} for i in range(start, start + 100)],
            "links": {"next": f"{BDL_API_BASE_URL}/units?page={page + 1}"} if page < 99 else {},
        }


def scan_pages(config: BDLConfig, *, first_only: bool) -> None:
    with _Pages(config) as client:
        # Older revisions expose only the eager public API.
        streaming = hasattr(client, "iter_results")
        rows = client.iter_results("units") if streaming else client.fetch_all_results("units", show_progress=False)
        count = 0
        for row in rows:
            if row["id"] != count:
                raise RuntimeError("Pages returned out of order")
            count += 1
            if first_only:
                break
        if count != (1 if first_only else 10_000) or client.requests != (1 if streaming and first_only else 100):
            raise RuntimeError("Unexpected record or request count")


def cases(directory: Path, router: respx.MockRouter) -> dict[str, Callable[[], object]]:
    config = BDLConfig(
        api_key=None,
        proxy_url=None,
        cache_backend=None,
        quota_cache_enabled=False,
        quota_cache_file=str(directory / "client.json"),
        custom_quotas=None,
        request_retries=0,
    )

    cached_config = BDLConfig(
        api_key=None,
        proxy_url=None,
        cache_backend="file",
        quota_cache_enabled=True,
        quota_cache_file=str(directory / "client.json"),
        custom_quotas=None,
        request_retries=0,
    )
    route = router.get("https://bdl.stat.gov.pl/api/v1/version").respond(json={"version": "offline"})

    def first_request() -> None:
        with BDL(config) as client:
            if client.api.version.get_version() != {"version": "offline"}:
                raise RuntimeError("Unexpected version response")

    multi_config = BDLConfig(
        api_key=None,
        proxy_url=None,
        cache_backend=None,
        quota_cache_enabled=False,
        custom_quotas={900: 100},
        request_retries=0,
    )
    endpoints = ("data", "units", "variables", "subjects", "years")
    for name in endpoints:
        router.get(f"{BDL_API_BASE_URL}/{name}").respond(json={"endpoint": name})

    def multi_endpoint() -> None:
        with BDL(multi_config) as client:
            for name in endpoints:
                if getattr(client.api, name).fetch_single_result(name) != {"endpoint": name}:
                    raise RuntimeError(f"Unexpected response for {name}")

    # Populate SQLite before measuring the cost of a new client reading a cached response.
    with BDL(cached_config) as client:
        client.api.version.get_version()

    def cached_request() -> None:
        before = route.call_count
        with BDL(cached_config) as client:
            response = client.api.version.get_version()
            if response != {"version": "offline"} or route.call_count != before:
                raise RuntimeError("Expected a file cache hit")

    units = [{"id": f"{i:012}", "name": f"Unit {i}", "level": 6} for i in range(2_000)]
    rows = [
        {
            "id": unit["id"],
            "name": unit["name"],
            "values": [{"year": str(y), "val": i + y, "attrId": 1} for y in range(2005, 2025)],
        }
        for i, unit in enumerate(units)
    ]
    access = DataAccess(SimpleNamespace(get_data_by_variable=lambda **kwargs: rows))

    def normalize() -> pd.DataFrame:
        frame = access.get_data_by_variable("3643")
        if len(frame) != 40_000 or frame["val"].iat[-1] != 4023:
            raise RuntimeError("Unexpected observation count or value")
        return frame

    values = pd.DataFrame(
        {
            "count": [str(i) for i in range(40_000)],
            "value": ["1.5", "2.75", None, "4.25"] * 10_000,
            "flag": ["true", "false"] * 20_000,
            "name": ["Warszawa", "Poznań"] * 20_000,
        }
    )
    facts = pd.DataFrame({"unit_id": [unit["id"] for unit in units] * 20, "val": range(40_000)})
    lookup = pd.DataFrame(units)

    def enrich() -> pd.DataFrame:
        frame = _merge_enrichment(facts, lookup, UNITS_SPEC)
        if len(frame) != 40_000 or frame["unit_name_enriched"].iat[-1] != "Unit 1999":
            raise RuntimeError("Unexpected enrichment result")
        return frame

    # Keep the same history for every sample, including the warm-up.
    cache = PersistentQuotaCache(cache_file=directory / "quota.json")
    quotas: QuotaMap = dict.fromkeys((900, 3600, 43200, 604800), 2_000)
    # Keep timestamp precision (and the amount of JSON to parse) stable between runs.
    now = int(time.time())
    for period in quotas:
        cache.set(f"anon_{period}", [now - i / 10 for i in range(1000, 0, -1)])
    limiter = RateLimiter(quotas, is_registered=False, cache=cache)

    def quota_roundtrip() -> None:
        reservation = limiter.acquire()
        if reservation is None:
            raise RuntimeError("Expected a quota reservation")
        limiter.release(reservation)

    return {
        "client_first_get": first_request,
        "client_file_hit": cached_request,
        "client_five_endpoints": multi_endpoint,
        "pagination_first_row": lambda: scan_pages(config, first_only=True),
        "pagination_all_rows": lambda: scan_pages(config, first_only=False),
        "infer_types_40k": lambda: BaseAccess._infer_dtypes(values),
        "data_by_variable_40k": normalize,
        "join_units_40k": enrich,
        "file_quota_4x1k": quota_roundtrip,
    }


def measure(run: Callable[[], object], repeat: int, memory: bool) -> dict[str, Any]:
    run()  # warm up imports and internal caches
    samples = []
    for _ in range(repeat):
        gc.collect()
        start = time.perf_counter_ns()
        result = run()
        samples.append((time.perf_counter_ns() - start) / 1e6)
        del result
    center = median(samples)
    stats = {
        "median_ms": center,
        "mad_ms": median(abs(sample - center) for sample in samples),
        "samples_ms": samples,
    }
    if memory:
        gc.collect()
        tracemalloc.start()
        try:
            run()
            stats["peak_bytes"] = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=9)
    parser.add_argument("--memory", action="store_true", help="Measure peak traced allocations in a separate run")
    parser.add_argument("--output", type=Path, help="Save samples and environment as JSON")
    parser.add_argument("--compare", type=Path, help="Show speedups relative to an earlier JSON report")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")

    environment = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "pandas": pd.__version__,
        "httpx": httpx.__version__,
        "numpy": version("numpy"),
        "hishel": version("hishel"),
        "respx": version("respx"),
    }
    previous = json.loads(args.compare.read_text(encoding="utf-8")) if args.compare else None
    if previous and previous["environment"] != environment:
        sys.stderr.write("Warning: the baseline environment differs from the current environment.\n")

    results = {}
    with TemporaryDirectory() as tmp, respx.mock(assert_all_called=True) as router:
        for name, run in cases(Path(tmp), router).items():
            stats = results[name] = measure(run, args.repeat, args.memory)
            summary = f"{name:24} median {stats['median_ms']:8.3f} ms   MAD {stats['mad_ms']:6.3f} ms"
            if args.memory:
                summary += f"   peak {stats['peak_bytes'] / 2**20:6.2f} MiB"
            if previous and name in previous["results"]:
                baseline = previous["results"][name]["median_ms"]
                summary += f"   {baseline / stats['median_ms']:.2f}x"
            sys.stdout.write(summary + "\n")

    if args.output:
        report = {"environment": environment, "results": results}
        args.output.parent.mkdir(exist_ok=True, parents=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

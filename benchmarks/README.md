# Measuring pyBDL performance

Run the suite from the repository root with the development dependencies installed.
It uses synthetic data, a mocked HTTP transport and temporary caches. It sends no
requests to GUS and needs no API key.

```bash
uv sync --group dev
make benchmark
```

## Comparing changes

Save the first report before editing the library. Then run the second command
on the same machine with the same Python environment and benchmark script.

```bash
uv run --no-sync python benchmarks/run.py --repeat 15 --memory --output .cache/benchmarks/before.json
uv run --no-sync python benchmarks/run.py --repeat 15 --memory \
    --compare .cache/benchmarks/before.json --output .cache/benchmarks/after.json
```

To measure a revision that predates the script, extract just its package into a
temporary directory. This keeps the current checkout and environment intact.

```bash
baseline_dir=$(mktemp -d)
git archive ac15603 pybdl | tar -xf - -C "$baseline_dir"
PYTHONPATH="$baseline_dir" .venv/bin/python -P benchmarks/run.py \
    --repeat 15 --memory --output .cache/benchmarks/ac15603.json
make benchmark BENCHMARK_ARGS="--repeat 15 --compare .cache/benchmarks/ac15603.json"
```

Each case runs once to warm up, then nine times by default. The timer excludes
fixture creation, garbage collection between samples and memory profiling.
The JSON report includes each sample and dependency versions.

- **Median** measures typical elapsed time. Lower is better.
- **MAD** is the median absolute deviation from that median. Repeat the comparison
  if the difference is close to the observed variation. Reverse the run order
  to check for thermal or background load effects.
- **Speedup** divides the baseline median by the current median. A value of
  `2.0x` means the operation took half as long.
- **Peak** measures allocations visible to `tracemalloc` in one additional run.
  Native buffers can fall outside this measurement. Use a process memory profiler
  to estimate total resident memory.

## Workloads and reference measurements

The following local run used 15 samples per case on macOS arm64 with Python
3.13.11, pandas 3.0.3, NumPy 2.5.0, httpx 0.28.1 and hishel 1.3.0. These
numbers illustrate how to interpret the reports. Re-establish the baseline
when the environment or workload changes.

| Case | Work per sample | ac15603 median | Updated median | Speedup |
| --- | --- | ---: | ---: | ---: |
| `client_first_get` | Open BDL, mock GET, close BDL with caches off | 77.18 ms | 4.54 ms | 17.00x |
| `client_file_hit` | Open BDL, SQLite hit, quota refund, close BDL | 81.51 ms | 6.85 ms | 11.89x |
| `infer_types_40k` | Infer numeric, nullable, boolean and text columns for 40,000 rows | 43.89 ms | 18.88 ms | 2.33x |
| `data_by_variable_40k` | Flatten 2,000 units × 20 years and construct the DataFrame | 85.58 ms | 37.06 ms | 2.31x |
| `join_units_40k` | Enrich 40,000 rows from an in-memory table of 2,000 units | 3.23 ms | 1.81 ms | 1.78x |
| `file_quota_4x1k` | Reserve and refund with 1,000 timestamps per window | 12.74 ms | 6.87 ms | 1.85x |

Peak traced allocations fell from 17.99 to 12.78 MiB for observation conversion
and from 2.26 to 1.03 MiB for the unit join. The client cases include local
HTTP setup and exclude real network latency. Compare each case only with the
same case in another run.

## Further experiments

- For pagination, serve 100 fixed pages locally and record time to first page,
  peak process memory, total rows, order and request count. Use this to evaluate
  processing batches without retaining all pages.
- For concurrent async clients, measure event-loop delay and p95 request latency
  with file quota tracking enabled. Verify the total reservations across workers.
- For live API checks, keep latency, HTTP 429 responses, retries and cache hits in
  a separate report. Use a fixed variable, years, page size and page limit.

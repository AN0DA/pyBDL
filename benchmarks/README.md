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

## Streaming, connection reuse and async file I/O

The regular runner includes three more workloads. `client_five_endpoints`
opens one client, sends five mocked GETs through distinct endpoints and
closes the client. The pagination cases generate 100 fresh pages of 100
records without retaining request history. They check order, count and the
number of requests. The runner consumes `iter_results` when available and
falls back to `fetch_all_results` on older revisions. The first-row case
stops after the first result of an unbounded query. The full scan processes
all 10,000 rows. Both cases exclude network time and pandas conversion.

Run the additional async benchmark with real file writes and an optional
delay per write. Use the same script and interpreter on each revision.

```bash
baseline_dir=$(mktemp -d)
git archive 9091ec4 pybdl | tar -xf - -C "$baseline_dir"
PYTHONPATH="$baseline_dir" .venv/bin/python -P benchmarks/run.py \
    --repeat 15 --memory --output .cache/benchmarks/9091ec4.json
.venv/bin/python -P benchmarks/run.py --repeat 15 --memory \
    --compare .cache/benchmarks/9091ec4.json
for delay in 0 5; do
    PYTHONPATH="$baseline_dir" .venv/bin/python -P benchmarks/async_quota.py \
        --repeat 15 --delay-ms "$delay"
    .venv/bin/python -P benchmarks/async_quota.py \
        --repeat 15 --delay-ms "$delay"
done
```

Each async sample submits 20 concurrent reservations, checks the resulting
quota and times a 1 ms heartbeat on the same event loop. The report includes
peak heartbeat delay, p95 completion time measured from batch submission
and elapsed time for the whole batch. Compare the medians across samples.

### Local comparison with 1.1.2

This run used 15 samples per case on macOS arm64, Python 3.13.11, pandas
3.1.2, httpx 0.29.0 and hishel 1.4.0. Memory is a separate traced run.

| Measurement | 9091ec4 | Updated |
| --- | ---: | ---: |
| Five endpoints | 18.86 ms | 4.65 ms |
| First row | 1.69 ms | 0.08 ms |
| Full scan | 1.96 ms | 1.78 ms |
| Full scan peak allocations | 2.62 MiB | 0.04 MiB |
| Peak loop delay, local disk | 6.62 ms | 0.12 ms |
| Total batch time, local disk | 7.67 ms | 10.53 ms |
| Peak loop delay, 5 ms added per write | 147.82 ms | 0.27 ms |
| Total batch time, 5 ms added per write | 148.88 ms | 143.77 ms |

Worker dispatch adds overhead on a fast local disk. The main gain is the
time available to other tasks during file I/O. Keep live GUS latency,
retries, HTTP 429 responses and HTTP cache hits in a separate report.

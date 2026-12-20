# Benchmark results

Run commands from the repository root. Python 3.11 or newer with the standard library is enough to render, export, validate and publish recorded results. Only capture needs Rust.

## Use the published numbers

```sh
python3 benchmarks/bench.py render --check
python3 benchmarks/bench.py export > /tmp/scandal-results.json
python3 benchmarks/bench.py render
```

The [benchmark index](../docs/benchmarks.html) shows results by workload and filters by integration.
Each study names its controls and links to the measurements. Keep pushdown enabled in the main
comparison. A paired run without pushdown helps identify where to optimize. Report both
when that control is available.

The [scan study guide](scan-study.md) covers projection, first and repeat queries, aggregate
pushdown, simulated I/O limits, position deletes, Lance, Iceberg and the full ClickBench run.
For the six standard suites, [published.json](published.json) selects the runs.
[Archive](archive.json) locates the historical samples. New captures live under
`docs/measurements/<name>/<suite>/` after publication. Keep the raw files and manifests.
The [research archive](../docs/benchmark-archive.html) keeps its original controls.

`render` generates the study pages, recomputes [the report](../docs/results.md) and [website data](../docs/results.js) and replaces the marked sections in the [README](../README.md), [benchmark notes](../docs/BENCHMARKS.md) and [taxi example](../docs/docs.html). Open [the interactive page](../docs/benchmarks.html) directly in a browser. The generated script works over file URLs. CI runs the offline tests and checks for stale output without timing queries.

The [pinned physical-core study](../docs/measurements/xeon-20261219-cores/README.md) is separate from the six publication suites. `render` validates its sample CSV and generates [core-data.js](../docs/core-data.js) for the interactive chart. Running the `scaling` suite refreshes only the configured-worker comparison.

`export` writes the six selected suites as JSON on stdout. For example, a template can read `sql.data.summary["TPC-H SF1"]["df-pq"].ratio`. Each record includes the selected run name, source, label and measurements. SQL timings are milliseconds. Each query has four medians in order of native Parquet, Scandal Parquet, upstream Vortex v1 and Scandal Vortex. The Markdown summary uses the geometric mean of the per-query Scandal / baseline time ratios. Below 1 favors Scandal.

The original SQL data covers 124 paired comparisons on a Xeon. Taxi, scaling and storage came from separate M5 runs. The historical probes and merge figures are rounded summaries with links to their original reports. The old storage simulation used 50 ms. Current binaries use 30 ms. Compare like-for-like runs.

## Preview a change

Run `python3 -m http.server 8000 --bind 127.0.0.1 --directory docs` and open
[the local index](http://127.0.0.1:8000/benchmarks.html).

For pull requests that change `docs/`, the [preview workflow](../.github/workflows/docs-preview.yml)
packages the committed site as a GitHub Actions artifact for 30 days. Sign in to GitHub,
download it from the workflow run, extract the ZIP and open `benchmarks.html`.
For same-repository PRs a bot updates a single download link and removes its comment
when the PR closes. GitHub Pages continues to publish `docs/` from `develop`.

## Capture

The [local Iceberg comparison](iceberg.md) runs Scandal, DataFusion’s native Iceberg provider and DuckDB on the same v3 snapshot. It has separate Python dependencies and produces a standalone CSV.

Use a checkout with Ohm installed and the usual build prerequisites for the hosts you select. The runner checks for Ohm, builds the locked workspaces with `cargo +ohm -Zohm-defaults=no`, and finds executables from Cargo’s JSON output. It uses the optimized `samply` profile with 16 codegen units, debug info and incremental compilation disabled. On systems with a low file limit, raise the shell’s soft limit before building.

```sh
python3 benchmarks/bench.py run publication --dry-run
python3 benchmarks/bench.py run smoke
python3 benchmarks/bench.py run sql --name before --queries Q6,CB-Q2 --workers 8
# Repeat after changing the implementation, on the same machine.
python3 benchmarks/bench.py run sql --name after --queries Q6,CB-Q2 --workers 8
python3 benchmarks/bench.py compare --base before --candidate after
```

| Suite | Workload |
| --- | --- |
| `smoke` | One DataFusion Q6 warm iteration. Creates the SF1 and synthetic ClickBench inputs for subsequent DuckDB runs. |
| `sql` | All 22 TPC-H SF1 and nine ClickBench 10M queries for both hosts. Filters accept `--host df`, `--host duck` and `--queries Q6,CB-Q2`. |
| `taxi` | Dense, selective and LIMIT scans on local and live public S3 data in both hosts. Requires `--mirror`. |
| `scaling` | ClickBench Q2 and separate SUM and AVG controls at 1, 4, 8 and 18 workers. The published chart shows Q2. |
| `storage` | Simulated DataFusion Q6, CB-Q2 and CB-Q24. I/O counters come from the median-time execution. |
| `probes` | Random lookups with and without the cache on simulated storage. |
| `merge` | Keep all rows with 65,536 and 8,192 keys per page, locally and on simulated storage. |
| `publication` | The six full suites in sequence. Requires the taxi setup. Capture and publication are separate commands. |

The default is five iterations per reader, after warmup for SQL and including the discarded first round for taxi. Use odd counts for storage and merge. SQL and storage default to eight workers. For a controlled run, set CPU affinity outside the runner, use an idle machine, and give the machine and storage a clear public label.

For taxi or the complete run, preinstall DuckDB’s matching `httpfs` extension. Place the public November 2023 [taxi.parquet](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/random_access/taxi/taxi.parquet) and [taxi.vortex](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/taxi/taxi.vortex) in the same directory. The runner also reads the public objects over the network. The remote DuckDB Vortex comparison has no upstream baseline.

```sh
python3 benchmarks/bench.py run publication --mirror ./target/bench-data/taxi \
  --name reference-1 --label "Xeon development server, local NVMe"
```

Captures go to `target/benchmarks/<name>/`. Names default to UTC timestamps. Each suite has harness output, diagnostic logs, a derived `summary.json` and a `manifest.json` with the commands, Git revision, dirty flag, compiler, CPU affinity where available and SHA-256 hashes of binaries, samples and local SQL or taxi inputs. A complete capture has a top-level `run.json`. A failed capture leaves its logs for inspection. Use a fresh name for a retry.

`compare` prints CSV for compatible SQL runs. Positive changes mean longer elapsed time. It checks the workload, worker count, rounds, platform, CPU affinity, compiler, profile and input hashes. Keep hardware, system load and cache conditions comparable yourself.

## Publish a reviewed capture

```sh
python3 benchmarks/bench.py publish reference-1
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
git status --short
```

Review the manifest and samples before publishing. Prefer a clean checkout for an attributable revision. Publication requires at least three rounds, a complete suite and matching sample hashes. SQL needs all queries and both hosts. A single-suite capture replaces only that selection. Each new name gets a fresh archive with the manifest and measured files. Local summaries and diagnostic files stay under `target/`.

Commit the new archive, selection and generated changes together. To restore an earlier selection, change its entry in [published.json](published.json) and run `render`. Publication only updates local files.

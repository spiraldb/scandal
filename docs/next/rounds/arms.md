# D103 comparison

At f76caba both integrations have both scans. DataFusion's persistent VortexFormat
selects V1 or V2 with VortexTableOptions.scan_v2. DuckDB's read_vortex selects
with VORTEX_SCAN_V2. The upstream and Scandal extensions both link DuckDB, so
build the same duckdb_native_suites example in separate Cargo workspaces.

Run `python3 benchmarks/arms/summary.py RESULTS.csv` to regenerate totals.csv and
worst.csv next to a median CSV. Ratios divide each query by the first engine.
The ten largest wall ratios are listed per suite, host, format, width and arm.

## Run

From the repository root run `python3 -B benchmarks/arms/run.py`. Add `--proof`
for T1, T6, T9, T18, C2, C13, C20, C24 at eight. Full runs cover T1–22
(TPC-H SF1) and C0–42 (ClickBench, all 100 files) at eight and the proof
list at one and 32. The ordinary quiet.sh allocation has 16 logical CPUs, so
32 workers oversubscribe it. The orchestrator should run the full command
after integration. No full suite was launched here.

The default directory is /mnt/nvme/sn/bench/arms-full (arms-proof for the proof).
Repeat the command to resume. Change `--out` under /mnt/nvme/sn/bench for new
binaries, data or SQL. A sample is saved by atomic rename after the process
exits. The JSON files record sessions, metrics and answer digests. Errors retry
on the next invocation. An incomplete or disagreeing comparison contributes
nothing to results.csv. Inspect errors.json and the exit status before using
totals. Long cases may cross the 112-second session boundary.

The reserved `--cursor DIR` takes a separate pair of example executables with
the same SCANDAL_ANSWER protocol, `compare --engines cursor` and
`MODES=cursor duckdb_native_suites`. No cursor code is on this branch.

| Arm | DataFusion | DuckDB | Filters and aggregate limits |
|---|---|---|---|
| first engine | both formats | both formats | Converted predicates and supported scalar and grouped reductions, residual expressions stay with host |
| new core | both formats | both formats | Same host rules as first engine |
| current Scandal | both formats | both formats | Its own filter and aggregate rules, including supported grouped reductions |
| cursor | — | — | Reserved for ngates/sn-cursor-host |
| Vortex V1 | Vortex | Vortex | Converted filters. DataFusion keeps aggregates. DuckDB can push supported ungrouped aggregates, excluding standalone count(*) |
| Vortex V2 | Vortex | Vortex | Same integration limits as Vortex V1 |
| DataFusion's own reader | Parquet | — | Parquet filters enabled. Host aggregates except statistics shortcuts |
| DuckDB's own reader | — | Parquet | Native filters and metadata shortcuts. Aggregation otherwise stays in DuckDB |

DataFusion and DuckDB each use their own Parquet reader only on that host.
Each reader gets a fresh process with the same glibc thresholds (D13), worker
settings and warmed OS file cache. The runner rotates the starting arm for each
query and repetition. Columns are independent medians of three measurements.
DataFusion includes table opening, planning and collection. DuckDB measures
query through materialization after view registration. Process CPU and Linux
syscr/rchar cover the query, excluding the counter read. Peak RSS in bytes is
for the entire process, including startup and answer formatting. Rows handed
over sum visible DataFusion scan outputs or DuckDB next_rows. Unknowns are blank.

Compare every repetition within host, format, query and width against the
first engine. Keep ORDER BY order and sort other answers with duplicates.
The suite adds tie breakers for ClickBench and T11. Compare SHA-256 digests
of framed cells after rounding doubles to ten significant digits. DuckDB
normalizes decimal width and rounds single precision to six significant digits.

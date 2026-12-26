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
| current Scandal | both formats | both formats | Its own filter and aggregate rules. DuckDB keeps groups with decimal SUM or AVG because the scan requires reorderable partials |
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


## Eight-worker proof

All 432 executions agreed within their comparison groups. The table shows wall
milliseconds, rounded medians of three. Compare arms within each host, format
and query. Each such group ran in one of four quiet.sh sessions. [All 144
medians](arms.csv) include CPU and physical work. Rerunning the command on
the completed directory skipped all samples and produced identical CSV.

| Host | Format | Arm | T1 | T6 | T9 | T18 | C2 | C13 | C20 | C24 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| DataFusion | Parquet | first engine | 91 | 54 | 197 | 143 | 268 | 1476 | 1300 | 205 |
| DataFusion | Parquet | new core | 103 | 65 | 199 | 251 | 327 | 1584 | 1277 | 236 |
| DataFusion | Parquet | current Scandal | 121 | 59 | 177 | 134 | 502 | 1958 | 1625 | 467 |
| DataFusion | Parquet | DataFusion's own reader | 153 | 80 | 217 | 139 | 170 | 1587 | 1707 | 152 |
| DataFusion | Vortex | first engine | 366 | 28 | 138 | 126 | 161 | 1558 | 308 | 647 |
| DataFusion | Vortex | new core | 89 | 28 | 171 | 231 | 165 | 1537 | 417 | 247 |
| DataFusion | Vortex | current Scandal | 79 | 26 | 127 | 106 | 228 | 1518 | 395 | 222 |
| DataFusion | Vortex | Vortex V1 | 149 | 30 | 164 | 246 | 110 | 1487 | 336 | 132 |
| DataFusion | Vortex | Vortex V2 | 148 | 29 | 154 | 169 | 126 | 1309 | 744 | 148 |
| DuckDB | Parquet | first engine | 80 | 46 | 179 | 115 | 212 | 1303 | 1322 | 173 |
| DuckDB | Parquet | new core | 109 | 65 | 165 | 135 | 272 | 1391 | 1212 | 196 |
| DuckDB | Parquet | current Scandal | 93 | 48 | 158 | 103 | 134 | 1245 | 1280 | 99 |
| DuckDB | Parquet | DuckDB's own reader | 96 | 48 | 167 | 112 | 141 | 1397 | 1074 | 141 |
| DuckDB | Vortex | first engine | 369 | 20 | 120 | 84 | 114 | 1132 | 299 | 101 |
| DuckDB | Vortex | new core | 79 | 25 | 128 | 121 | 139 | 1148 | 343 | 576 |
| DuckDB | Vortex | current Scandal | 70 | 21 | 112 | 87 | 117 | 1227 | 302 | 86 |
| DuckDB | Vortex | Vortex V1 | 66 | 32 | 121 | 99 | 80 | 1280 | 407 | 93 |
| DuckDB | Vortex | Vortex V2 | 64 | 28 | 113 | 94 | 85 | 1202 | 775 | 73 |

The first attempt found a binder failure in current Scandal for T1 and T18
on DuckDB in both formats. The grouped pushdown check now declines reductions
the scan rejects. Scalar decimal reductions and the other readers are unchanged.
The table uses a fresh run after that fix. Both aggregate_bounds tests and
2,000 generated_cases seeds passed. All examples used Ohm 1.100.0-18 release,
defaults disabled, LTO off, 16 codegen units, with DuckDB 2.0.0 on both builds.
The upstream build uses the cached DuckDB headers and library in Ohm's shared
build directory. Its generated files live in this worktree's target/arms.

Allow roughly **75–100 minutes** of machine time for 4,374 samples, plus builds
and waits for quiet.sh. The earlier two-engine suite took about 420 seconds of
summed eight-worker query medians across both hosts and formats. Scaling that
by the arm counts and three rounds gives about 47 minutes at eight before
startup, cache warming and the short lists. The proof spent about 169 seconds
in queries across 212 seconds of allocated sessions. Native-reader costs and
one-worker cases are the main uncertainties. With cursor the matrix grows to
5,346 samples, roughly 90–125 minutes at comparable costs.

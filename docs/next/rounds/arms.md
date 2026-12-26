# D103 comparison

At f76caba both integrations have both scans. DataFusion's persistent VortexFormat
selects V1 or V2 with VortexTableOptions.scan_v2. DuckDB's read_vortex selects
with VORTEX_SCAN_V2. The upstream and Scandal extensions both link DuckDB, so
build the same duckdb_native_suites example in separate Cargo workspaces.

Run `python3 benchmarks/arms/summary.py RESULTS.csv` to regenerate totals.csv and
worst.csv next to a median CSV. Ratios divide each query by the first engine.
The ten largest wall ratios are listed per suite, host, format, width and arm.

[Probe use cases](../probes.md). Keep Top-N position reads and use a cost estimate for the DataFusion rewrite. Q23 saves 211 MB in DataFusion and 196 MB in DuckDB at ten. DataFusion loses 120 MB at k=1,024.

Defer general join rewrites. The star join already selects the 9,760 survivors and needs all 636 payload pages. A live set matches sorted semi within 0.05 MB on local Parquet. Investigate Vortex pruning first. Cursor reads 46 key blocks remotely against nine locally. A remote literal list still reads all 46. Exact anti exclusion saves about 9 MB on both formats.

Next, use a pinned snapshot and one ordinary scan per batch of positions or keys. Bound retention for repeat readers. The old cache cuts seven warm Parquet position waves from 400 GETs to 14 at 30 ms. Estimate 750–1,350 lines including FFI. Leave both probe drivers behind.

SQL, plans, methods and counts are in `/mnt/nvme/sn/bench/probes`. No engine changes.

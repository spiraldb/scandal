# DuckDB planner statistics

Next and shipped now feed the same selectivity, integer-domain and NDV logic.
Next caches each requested field from complete resident zones on the pinned file.
DuckDB directory parsing keeps the table bounds it already passed. No segment
or optional metadata reads, new Plan fields or changes to replay identity.
The common serializer already includes pushed predicates. With matching statistics
DuckDB shares T11 again. Deferred deletes or unopened children still mean an
estimate on Next. Shipped can count deletes it has already read.

At eight threads all 22 SF1 TPC-H JSON plans match after renaming the function.
EXPLAIN ANALYZE agrees on dynamic filters, including two on T3 and three on T10.
T21 has the same semi/anti join order. T11 went from six file scans to three.
On 43 ClickBench queries over 10M rows each in Parquet, Vortex and DuckDB,
only CB23 differs on joins, dynamic filters or scan count. Shipped joins two
scans with a row-ID filter. Next lacks positional fetch and scans once.
Aggregate and projection pushdown differences remain outside this change.

Typed rows matched DuckDB on all 151 cases at eight threads (duckqueries SQL,
tie breaks and tolerances). Extension tests passed, 128 tests and three ignored
(two S3, one external fixture). Tracked adapter lines 25,687 → 25,748 (+61).
Ohm 1.100.0-18 with defaults and trust off, release without LTO, 16 codegen units.
No workspace suite, Loom or separate reader suites.

One quiet.sh session, three alternating pairs at 1 and 8 threads, Parquet only.
Changed physical plans exclude estimate-only differences.
TPC-H 2/3/5/7–11/13–22 and CB 2–5/7–11/13/14/22/27/29/30/39/41.

Sums of query medians, shipped / Next. Requests and decimal MB at the adapter.

| Suite | Threads | Seconds | CPU seconds | Requests | MB |
|---|---:|---:|---:|---:|---:|
| TPC-H | 1 | 6.357/5.942 | 6.36/5.95 | 3074/3423 | 1027/1034 |
| TPC-H | 8 | 1.398/1.441 | 8.28/7.57 | 4273/3476 | 1044/1036 |
| ClickBench | 1 | 8.877/8.245 | 8.88/8.25 | 2596/2693 | 680/743 |
| ClickBench | 8 | 1.642/1.618 | 10.31/10.17 | 2615/2710 | 671/745 |

Both eight-thread totals are within 5%. T10 and T22 still took 47% and 58%
longer there despite lower CPU. The 110 s session, checks and plans are in
/mnt/nvme/sn/bench/duckstats. Totals cover changed queries only.

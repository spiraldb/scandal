# Remote footer discovery at 30 ms

One issued Scandal suffix read can produce different numbers of storage
requests. The DataFusion object-store driver sends a suffix GET. DuckDB's
filesystem opens a handle and translates the suffix into a positional read.
On the tested version of httpfs the cold open costs a HEAD before that GET.
The [864 checked executions](footer-opening.csv) include the native controls.

## First-use latency

Medians in milliseconds for a single worker and a single 1M-row ClickBench
file. Each cell shows baseline → candidate. Native is the control run with
the candidate harness. H-MIXED computes count, minimum, maximum and sum.
H-LIMIT filters, orders and returns 100 rows.

| Host | Format | H-COUNT | H-MIXED | H-LIMIT | Native H-COUNT |
|---|---|---:|---:|---:|---:|
| DataFusion | Parquet | 73.25 → 42.19 | 109.72 → 79.43 | 109.53 → 81.25 | 97.85 |
| DataFusion | Vortex | 71.36 → 39.80 | 105.49 → 77.35 | 106.47 → 78.92 | 96.91 |
| DuckDB | Parquet | 100.82 → 70.32 | 140.49 → 115.02 | 137.41 → 106.08 | 70.18 |
| DuckDB | Vortex | 101.76 → 68.77 | 135.81 → 104.39 | 147.85 → 115.54 | 69.77 |

With eight workers the H-MIXED medians for Parquet and Vortex respectively
were 107.95 → 76.96 and 105.48 → 75.05 ms on DataFusion, and
134.78 → 104.06 and 132.65 → 101.93 ms on DuckDB. The first-use request counts
were the same at both worker counts.

## What crossed the storage boundary

- DataFusion eager registration went from HEAD + GET to a single 256 KiB
  suffix GET in every candidate trial. The previous Parquet path used its
  known-size 512 KiB window after HEAD. Vortex previously read 256 KiB.
  Warm COUNT reused the registered provider and performed no I/O.
  Native DataFusion registered with HEAD + GET and issued an additional
  HEAD during COUNT. Larger footers and other indexes can need more ranges.
- DuckDB issued HEAD + two identical 1 MiB tail GETs before the change.
  Direct cold SQL now needs HEAD + one tail GET. Both native readers
  also paid two cold requests, using 32 KiB for Parquet and 65,535 bytes
  for Vortex. Creating a view before starting the timer hides this work.
- On repeated direct SQL DuckDB revalidated a strong tag with one HEAD and
  reused parsed metadata. Warm COUNT fell from 97.06 to 33.22 ms for Parquet
  and from 98.49 to 33.76 ms for Vortex. Native Parquet still used two
  requests (64.09 ms). Native Vortex used zero (1.24 ms). The remaining
  round trip for Scandal protects against replacement between queries.
  The host must still provide stable bytes during a statement.
- The DuckDB adapter keeps the configured filesystem, credentials, and
  payload-cache controls. A single cold request would require a host
  operation that returns bytes and extent from a suffix on an unopened
  path. The tested DuckDB file API requires an open handle and an offset.

## Method

The baseline was develop at 9a8c3163 with the benchmark harness applied.
Both builds used optimized samply profiles, the same files, a 30 ms delay,
100 MiB/s and 3 MiB initial credit. DuckDB used a loopback HTTP server with
its external file cache disabled. DataFusion used a delayed ObjectStore.
These are simulated network costs. Compare readers within the same host.
Runner noise affects wall time.

For each of H-COUNT, H-MIXED and H-LIMIT, run five fresh processes at one
worker. Run three at eight workers for H-MIXED. Alternate reader order.
Each process checks the first and two subsequent materialized results
against another reader. The CSV records the reader, process trial, iteration
and timing. The registration column is zero for DuckDB because direct SQL
includes binding. For DataFusion, first-use times sum provider registration
and first SQL, each with its own bandwidth credit. Warm times measure SQL.
Startup counts cover DataFusion registration or the leading DuckDB HEAD and
tail requests in the HTTP trace. The heads, gets and bytes columns include
all query traffic. H-COUNT isolates these costs without payload reads.

After building the DuckDB duckdb_vtab_e2e test and the
datafusion_tpch_clickbench benchmark, set DUCK and DF to those executables.
Use the same generated hits files and run from the workspace root.

```sh
SCANDAL_HITS=target/bench-data/clickbench_sql SCANDAL_THREADS=1 \
  SCANDAL_DIRECT_SQL=1 SCANDAL_QUERIES=H-COUNT SCANDAL_WARM_ITERS=2 \
  python3 scripts/duck_hosts.py --duck "$DUCK" --store s3_30ms

"$DF" --sf 0.1 --cb-rows 1000000 --partitions 1 --iters 2 \
  --only hosts --query H-COUNT --first-batch --time-registration \
  --engine df-parquet,vortex-datafusion,scandal-df-pq+opt,scandal-df-vx+opt \
  --df-pushdown-filters true --store s3_30ms
```

For the reverse order set SCANDAL_REVERSE=1 on DuckDB and reverse the
comma-separated engine list on DataFusion. The default view-based
qualification continues to measure queries after setup.

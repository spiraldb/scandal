# Reading a scan

`Scan::stats()` survives cancellation and completion. DataFusion publishes
its `metrics()` through MetricsSet. DuckDB 2.0 calls `to_string` before
execution and `get_metrics` for operator extra info. The plan shows
projections, estimates where known, filters, reductions and requested
limits or Top-N. Residual predicates stay on the host Filter node.

* `files` counts directory slots, or one dense root. `files_opened`
  counts files admitted for planning, including resident footers.
  `files_excluded` includes catalog and footer exclusions, so it can
  overlap opened. A limit can leave files unvisited. Paths discarded
  before binding and metadata-only results without a Scan are outside it.
* `rows_considered` counts admitted root rows before filtering, without
  directory gaps. `rows_delivered` counts scan output including partials.
  `values_tested` counts exact evaluations, including repeat visits.
  `test_1`, `test_2`, … sample the picker on the first stretch. Values
  are one-based conjunct numbers in delete, required, dynamic order.
  The order can change on every stretch.
* `zones_stats/index/bloom/dict/join/top` count whole zone exclusions.
  A map gets credit for newly rejected spans on its finest participating
  grid. Dynamic predicates take precedence over the supporting index.
  Dictionary counts are whole dictionary rejections. Zero optional
  counters are hidden. `map_ns` includes installing optional evidence
  and evaluating its proofs.
* `reads` and `bytes_read` count issues, including abandoned work and
  zero-byte discovery. `read_ns` sums successful live flight durations,
  overlapping or otherwise. `bytes_decoded` is encoded array size at page
  decode, before export. `decode_ns` sums successful decoder intervals.
  `store_hits` counts values installed from the shared store during
  execution. Neither binding nor reusing a scan-local slot adds a hit.
  Worker counters publish on return from a poll. Live snapshots can lag.

## SF10, DuckDB, eight workers

* Parquet Q7 and Q27 show date equality at the scan and 366 and 365
  date rows delivered. The sales scans deliver 76,659 and 25,041 rows
  from 28,800,991 each. Check the plain plan for the join estimates.
* Vortex Q37 and Q82 expose 15,975 and 15,713 inventory zones pruned
  by joins and 37 and 30 ms in maps. This locates the work. Separating
  the expense of the item and date maps still takes a profile.
* Vortex Q88 shows eight sales scans reading 54 MB apiece. The join
  tree explains why they cannot share the same subtree.

## Overhead

DuckDB and DataFusion, Parquet, T6 / C6 / C42. CPU ratios against
90fec2db8 with `ab.py -w 1 -r 31` are .999 / .996 / 1.000 and
1.008 / .988 / 1.004. At eight workers with eleven pairs they are
.997 / 1.045 / .998 and .939 / .947 / 1.000. Extending noisy DuckDB
C6 to 31 new pairs gives .986. All answers match. The intervals include
parity and extend beyond 1% overhead.

| Use | Decision | Evidence |
|---|---|---|
| Wide Top-N | Keep the position scan now | On ten ClickBench shards Q23 fell from 1,142 to 430 MB in DataFusion. The single-file DuckDB case fell from 866 to 322 MB. |

## Evidence

[Row fetch](rounds/rowfetch.md) measured those Parquet reads with one worker. Q24–26 project only SearchPhrase, already needed for the predicate or sort.
DataFusion's shared `TopKRule` requires a positive fetch at most 1,024 and at least four deferred columns. DuckDB decides in its optimizer, with `late_materialization_max_rows` defaulting to 50 in its v2 headers.
Both start another scan and plan its work. DataFusion's `NextExec::fetch_rows` shares the table, file snapshot and first footer. DuckDB's `Bound::start` shares snapshots, root and resident statistics.
Other files can need their footers again. Neither second pass inherits the first scan's byte and decode slots.

## Design

Keep `Query.rows` in snapshot coordinates and return `Batch.rows`. The host restores winner order.

## Open question

Which workload should pay for keeping more than the root between scans?

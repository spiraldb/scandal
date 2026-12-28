# Taking positions

`NextTable::take` shares the table's directory, revisions and Store. Each client
has its own Gather and polls its reads. Announce up to the limit reported by max_batch_rows()
per ID. Cancel by ID, or end and drain. Drop aborts outstanding work.
The Rust stream yields Delivery. `arrow()` gives (ID, live rows, missing
input ordinals). Gaps, out-of-range and deleted addresses are missing.
Announce and cancel on either handle. A suspended poll hands back exclusive
borrowing rights. Errors abort outstanding reads. A resolved Iceberg directory
is shared between clients. See scandal-next-datafusion/examples/epoch.rs. There is no forecast for
unseen positions. Increase lookahead while pages_decoded per row falls.
[Two batches](lookups2.md) suffice for these Parquet and Vortex blocks.

One driver, 32 files, 524,288 shuffled rows in batches of 1,024, eight announced.
The lookup fixture has two integers and a 64-byte string. The fixed-width
control keeps k and id and writes k × 13 as a third integer. All four decode
96 blocks. Local CPU ms from ab.py include checking k and Arrow export.
The sequential scan starts with plans open and has no scatter.

|Format|Shuffled probe / take|Scan / take|Fixed scan / take|Fixed extra ns/row|
|---|---:|---:|---:|---:|
|Parquet|950 / 284|34 / 278|22 / 99|146|
|Vortex|705 / 288|33 / 254|13 / 88|144|

Fixed-width medians of three pairs cost 188 and 169 ns/row end to end.
The last column subtracts the sequential scan. The string mix costs 531 and
484 ns/row (one pair). These include different codecs and writers.
Every local delivery checks 32 pinned paths, 16,384 checks per epoch.
With validation only at end, fixed-width take measured 60 / 54 ms, 77 / 80
extra ns per row. That control can return stale rows under LIMIT.

A piece is a batch × column × file, 49,152 per epoch. Hardware counters
are disabled. Timestamp counter ticks and allocator calls per piece on
Parquet, normalized over the epoch, exclude host validation. Scheduling
includes wake-ups. Integer and string assembly are part of publication.

|Stage|Fixed ticks / allocations|String mix ticks / allocations|
|---|---:|---:|
|Admission and routing|160 / 0.06|347 / 0.06|
|Block work including decode, selection, ranks and distribution|1,240 / 0.32|4,829 / 0.41|
|Publication including credit|1,950 / 0.68|16,545 / 1.06|
|Integer assembly|1,778 / 0.24|2,250 / 0.17|
|String assembly|—|13,501 / 0.26|
|Retire|42 / 0.004|82 / 0.004|
|Arrow export|130 / 0.14|617 / 0.26|

Complete resident ranges share one ordinal map across fields. File ordinals
index whole-file blocks directly. Gaps, partial blocks and deletes still go
through the plan. Validity follows the same lanes. Nullable integers read
typed slices directly. Strings copy selected bytes into independent output
buffers. No block-sized interleave or per-piece array is needed for either.

Scan selects a page once per stretch, reuses matching rows and only filters a
slice when the count differs (execution/evaluation/planning.rs). The unsorted
100-key scan visits 90 column pages, with 21,996 / 26,200 allocations on
Parquet / Vortex against 17,495 / 20,629 for a full scan. It pays for filtering
but has no map back to a shuffled batch.

## SQL

A position is the file ordinal times 2^40 plus the physical row before deletes
or filtering. Use the complete directory. Pruning cannot renumber a file.
Name the column explicitly. Equality and IN restrict rows as a set.

```sql
select addr, x from next_parquet('a.parquet', position='addr') where addr in (2,4);
select x, score from next_take_parquet('a.parquet', (from scores), position='addr');
```

DuckDB takes a UBIGINT column named addr from scores. Use the same suffix
as the scan, e.g. next_take_vortex. In DataFusion register the table returned
by `table.with_position("addr").await?` and install `register_rules` on the
session builder. For `select x, score from scores join t on scores.p=t.addr`
a bare inner equality on UInt64 feeds PositionGather from either side.
Both align input columns by ordinal, preserving repeats and dropping NULL,
deleted and missing matches. Outer joins and residual checks stay in SQL.

Raw integers identify rows only inside one binding. Save the revision with
external addresses and supply it again, including when producing the addresses.
DuckDB exposes `select revision from next_revision_parquet('a.parquet')`.
Pass `revision='…'` alongside position on the scan and take. DataFusion exposes
`table.position_revision().await?` and `table.at_revision(&saved).await?`
before with_position or take. The token covers names and validators in order.
Reordered or changed files fail binding. Local files are checked before
delivery. Remote versions are checked when opening the stream and on its
reads. Cached rows belong to that pinned snapshot. Unstable validators preclude saving.

## Position joins on the lookup fixtures

One worker, three payload columns and score. Native SQL joins on stored dense
k, Gather uses file positions. Check row counts and k against each score.
Local CPU ms per ab.py pair include SQL planning, DuckDB binding and execution.
DataFusion excludes registration and uses batches of 16,384. RandomProbe
starts with open plans. The last column is wall ms on the 30 ms object_store
link, one run per arm. DuckDB uses local files only. P is Parquet, V Vortex.

|File|Rows|Input|DuckDB native / take|DataFusion native / take|Probe / DataFusion take|Remote DF native / take / probe|
|---|---:|---|---:|---:|---:|---:|
|P|1|sorted|26.8/7.9|11.0/4.3|3.5/5.4|148/40/36|
|P|1|shuffled|15.4/5.5|17.9/6.2|3.5/4.7|149/37/36|
|P|100|sorted|47.6/35.5|66.0/44.8|52.0/33.5|2142/100/80|
|P|100|shuffled|51.7/39.0|71.4/39.7|71.8/50.2|2143/86/81|
|P|10000|sorted|45.2/49.7|62.8/46.1|72.4/56.3|2237/72/104|
|P|10000|shuffled|49.3/49.9|88.8/68.1|63.1/49.0|2246/75/94|
|V|1|sorted|14.0/4.5|17.5/4.6|2.6/3.5|159/43/37|
|V|1|shuffled|23.6/6.8|17.2/4.8|2.7/3.6|169/42/37|
|V|100|sorted|48.0/22.6|61.3/29.2|54.8/24.9|1322/94/83|
|V|100|shuffled|48.1/23.1|61.2/31.3|34.7/24.5|2150/78/59|
|V|10000|sorted|46.8/33.1|64.2/44.9|56.3/32.0|1902/129/85|
|V|10000|shuffled|51.7/43.6|68.3/50.0|31.3/34.4|1320/110/58|

DuckDB announces the following vector before draining the previous one.
For 10,000 shuffled positions, three paired CPU ratios have median 1.04
on Parquet and 0.84 on Vortex. The table gives median times for these two
cells. Only the remote 100 sorted rows include the fresh directory check
in the timed take (100 ms on Parquet and 94 ms on Vortex). Other SQL
cells are reference samples from the lookup fixtures.
In a delivery trace the first vector needs all 96 blocks, 55 ms on Parquet
and 46 on Vortex. Each remaining delivery takes 1–1.5 ms with no decode.
Among 102 PC samples in the Parquet executable during SQL, 49 were in Zstd
sequence decoding, 12 in plain byte-array views and three in Batch::publish.
This profile excludes DuckDB shared-library code.

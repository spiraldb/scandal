# Taking positions

`NextTable::take` shares the table's directory, revisions and Store. Each client
has its own Gather and polls its reads. Announce up to the session batch size
per ID. Cancel by ID, or end and drain. Drop aborts outstanding work.
The Rust stream yields Delivery. `arrow()` gives (ID, live rows, missing
input ordinals). Gaps, out-of-range and deleted addresses are missing.
See scandal-next-datafusion/examples/epoch.rs. There is no forecast for
unseen positions. Increase lookahead while pages_decoded per row falls.
[Two batches](lookups2.md) suffice for these Parquet and Vortex blocks.

One local ab.py pair per comparison, one driver, lookup fixtures, 32 files,
524,288 shuffled rows in batches of 1,024, eight announced, three columns.
CPU ms include Arrow export. The full scan reads sequentially without scatter.

|Format|Shuffled probe / take|Full scan / take|Take blocks|
|---|---:|---:|---:|
|Parquet|918 / 519|34 / 481|96|
|Vortex|631 / 477|26 / 429|96|

Directory fields widened to nullable need validity on the same lanes as
their values. Restricting reuse to fields without validity cost 6,144 decodes.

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
Reordered or changed files fail binding. Unstable validators preclude saving.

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
|P|100|sorted|47.6/35.5|66.0/44.8|52.0/33.5|2142/71/80|
|P|100|shuffled|51.7/39.0|71.4/39.7|71.8/50.2|2143/86/81|
|P|10000|sorted|45.2/49.7|62.8/46.1|72.4/56.3|2237/72/104|
|P|10000|shuffled|45.7/71.3|88.8/68.1|63.1/49.0|2246/75/94|
|V|1|sorted|14.0/4.5|17.5/4.6|2.6/3.5|159/43/37|
|V|1|shuffled|23.6/6.8|17.2/4.8|2.7/3.6|169/42/37|
|V|100|sorted|48.0/22.6|61.3/29.2|54.8/24.9|1322/94/83|
|V|100|shuffled|48.1/23.1|61.2/31.3|34.7/24.5|2150/78/59|
|V|10000|sorted|46.8/33.1|64.2/44.9|56.3/32.0|1902/129/85|
|V|10000|shuffled|52.2/67.2|68.3/50.0|31.3/34.4|1320/110/58|

DuckDB announces the following vector before draining the previous one.
At 10,000 shuffled positions it still revisits blocks across vectors and
loses to the native join. One-position SQL costs more than a direct probe.

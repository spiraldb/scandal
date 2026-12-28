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

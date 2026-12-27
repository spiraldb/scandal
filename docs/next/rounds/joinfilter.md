# DuckDB join filters after joined25

Ohm release, SF1 Vortex, ab.py -w 8 -r 3 on duckdb_native_suites
tpchv 8 0, cursor. Off disables DuckDB join_filter_pushdown only.
Each column is a separate paired CPU ratio. All five stored hashes matched.

|Query|Off/on at merge|Page handoff/merge, filters on|Off/on after|
|---|---:|---:|---:|
|T20|0.720|0.926|0.786|
|T9|0.609|0.602|0.934|
|T5|1.227|0.922|1.295|
|T21|1.038|0.970|1.055|
|T3|1.258|0.966|1.452|

The merge kept joined25's vector cut for candidates. Either T20 range
alone turned 34 lineitem handoffs into 458. T9 had 2,931. DuckDB
rechecks these rows, so the exporter can drain a projection over several
vectors. First and TopN keep their bounds.

## T20 at the merge

Eight-worker trace. The date test removed 5,091,760 of 6,001,215.
DuckDB supplied the supplier equality as required. Each pair of optional
lineitem bounds became one test. Times sum the scan clock around test_rows,
including selection. Prices are median CPU and other cost in ns per
stretch from the selected Finish term, already divided or amortized.

|Test in execution order|Calls|Evaluated|Removed|Elapsed ns|CPU price|Other price|Predicted cut|
|---|---:|---:|---:|---:|---:|---:|---:|
|s_nationkey = 3|1|10,000|9,588|114,666|0|102,188|0.5|
|l_suppkey 1–9993|23|909,455|631|33,489,286|184,339|205,835|0.000666|
|l_partkey 5–199879|23|908,824|564|34,797,694|187,552|331,722|0.000583|

Separate runs omitted either or both optional inputs before binding.
Lineitem always had 23 decision intervals. Physical reads vary with
coalescing. Comparing the union of byte ranges identified one extra
read per hint, at offsets 155501920 and 155504536 respectively for
part and supplier. All other data was also needed for output.

|Lineitem hints|Reads|Additional bytes excluding padding|Handoffs|Rows removed after date|
|---|---:|---:|---:|---:|
|None|50|0|34|0|
|Part|82|2,612|458|569|
|Supplier|82|1,612|458|631|
|Both|83|4,224|458|1,195|

At one worker the same read counts were 73, 83, 83 and 84. The extra
cuts overlap. The required supplier equality changed supplier from
three reads to two with no unique payload and eight handoffs either way.

## Where pricing stops

All 46 optional picks had generation zero, no required test remaining
and a nonresident input. Ten supplier and eight part picks saw no
published sample yet. The rest saw history. Neither range ever emptied
a stretch. T9's l_suppkey rejected zero of 6,000,312 rows. Even after
40 samples its predicted rejection was 9.54e-8 and the next 267,504 ns
CPU plus 317,654 ns input bid still won.

In price.rs pick, advice is omitted only while an eligible required test
remains and bytes are unpaid. Then Finish ranks the remaining tests as
mandatory. History::probe in Proof::bid governs optional evidence, not
the row test. Late resident advice in current also expects a winner.
Changing the model requires a continuation that hands off without the
advisory test, pricing the work its rejections can actually avoid and
funding retries from opportunities even when the test was skipped.
Already required payload must stay payable on both sides. No picker,
price, or probe change here.

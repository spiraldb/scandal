# Probe execution and range proofs

DataFusion 56 opens both join inputs before polling the build. An empty
build partition can skip its probe. Deferring the entire probe reproduced
the nested partitioned join timeout. Dropping an opened stream reports
cancellation to the inner partitioned join. A stream never opened cannot.

The direct CollectLeft anti fixture lost its final row even with the rule
disabled. DataFusion counts completed probes, and the last one can emit
on either partition. The outer hash join requires redistribution here.
With that exchange the row survives. Repartition also takes its output
channel only on poll in DataFusion itself. Dormant channels remain possible.

Only a multi-input coalescer or sort-preserving merge above a scan consuming
this join's filter ID waits for first poll. If nobody polls its sole output,
no inputs start and no sibling waits. Statistics, order and pushdowns pass
through. Tree EXPLAIN names the node once. Like NextExec it has no codec.

Parquet, eight workers, three pairs with `ab.py -w 8` against the rule
disabled. DataFusion CPU ratios were 0.361 on Q2 and 0.338 on Q58.
Reads were 7.43 and 20.90 MB. Both matched the stored reader answers.

DuckDB range expressions bind once per snapshot. Unknown validity skips
zones requiring all non-null. Unsupported statistics disable the proof.
Counting expression evaluations on Parquet at eight workers gave 63 → 30
on T9 (23 singles, six groups of six and one of four). Q37 stayed at 101
because each decision saw one zone. Both answers matched the controls.
Q37 used table aliases in the native runner and matched the stored answer.

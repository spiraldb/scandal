# Joined22

Merged the requested tips in order. All merged without textual conflicts.

|Branch|Tip|Merge|
|---|---|---|
|joined15|7a6273030|eebfcfc08|
|posdel|73476fe0f|411c83ddb|
|mergefn|1d89b8244|9672dfd8d|
|prune|e319abde9|88980a772|

Gate logs and raw measurements live under /mnt/nvme/sn/bench/joined22.

## Gate

Both workspace Clippy invocations passed with warnings denied, including benches and examples.
The six group-by unwraps predate the merge. Rustfmt, lint fixes and adapter build fixes are
separate from the merge commits. The benchmark renderer and 19 Python tests passed.
Execution replay covered five controls (ten replays), three corpus records, and refusal of both
metadata-only and missing inputs.

* The dictionary test required a complete proof even on tiny runs where sorting costs more than
  testing. It now exercises the sorted index built by a prior large run. The unordered idle-worker
  test still checks the chosen read and forbids duplicate reads, then compares all returned rows
  across batch cuts. Both passed on rerun.
* Seed 1992 hit the simulator's cumulative 300,000 busy-step cap twice. A trace showed
  1,178 batches at 300k total steps and 1,317 at 340k, then completion. The simulator now
  bounds work between batches and bounds deliveries separately.
* The old Parquet membership fixture priced a miss at 436 µs including the residual
  against 367 µs direct. A 600k-row chunk makes the proof worthwhile. The 47-byte
  filter on constant chunks still wins after three misses at 100 µs. At 600 µs one
  failed retry sends the last two groups straight to data. Both range traces are tested.
* Tablet at 100 µs priced a vocabulary check at 150 µs against 34 µs direct.
  The test checks exact city ranges for three nonzero waits and vocabulary only for zero.
* Pre-merge compact() converted map entries to plain lists. Seed 2 with leaves 0, 6, 7
  reproduces the rejection. Restore the list view required by Map before replacing slots.
* Deterministic, threaded and naive simulator oracles each passed 2,000 cases.
  Parquet level files and random nested cases passed 2,000 each.

## Final coverage

|Gate|Result with targeted reruns|
|---|---|
|Workspace fmt and both CI Clippy commands|Pass|
|All features|2,448 passed, 47 ignored|
|Scandal without defaults|1,051 passed, 20 ignored|
|DuckDB serial|399 passed, 3 ignored|
|Doc tests|14 passed|
|Loom and CI log checks|8 scandal, 1 next, 19 core passed|
|Generators|2,000 cases per configurable campaign or more|

The interruption stopped six tests with 419 still unstarted. Combined logs cover the
2,447 nonignored tests in list.json plus the map regression. The four scan failures,
two Bloom expectations, three map errors and tablet range expectation passed on rerun.
Two DuckDB plan assertions expected sum_no_overflow even for DECIMAL(38) partials
and dedicated count and average merges. All three aggregate_bounds tests passed
with the actual operators and SQL answer checks. No full second gate.

## Eight workers

All 780 answers matched the stored cursor hashes (65 queries × two hosts × two formats ×
three arms). Ohm release binaries used integrated sources at 86ea3ee54, before later gate
fixes including compact map entries. The first 429 samples ran under quiet.sh, the rest
on the busy machine after the timing change. No second sweep. Files in the directory
above include raw.jsonl, summary.csv (520 comparisons), paired.jsonl and confirmed.csv.

Where the single run lost over 10% CPU or wall, we ran 98 pairs worst wall first,
using python3 /mnt/nvme/sn/ab.py -w 8 -- BASE -- JOINED, three alternating rounds.
pairs.py records exact commands. Of these, 49 lost over 10% CPU and two more lost
over 10% wall alone. Sorted by paired median CPU ratio. Counts come from the single
run. Wall ratios include alternating process pauses and are particularly uncertain on
short queries. Contributors are hypotheses from SQL shape and I/O, without profiles.
No performance repairs. Reader means the host's own reader.

|Host|Format|Query|Against|CPU ×|Wall ×|Reads joined/base|Bytes Δ %|Likely contributor|
|---|---|---|---|---:|---:|---:|---:|---|
|DuckDB|Vortex|T20|reader|2.649|1.273|102/53|-7.5|Partsupp and lineitem join filters and correlated aggregation with smaller reads|
|DuckDB|Vortex|T20|current Scandal|2.462|1.633|102/134|+0.0|Partsupp and lineitem join filters and correlated aggregation|
|DuckDB|Vortex|T9|reader|2.161|1.633|269/37|-1.2|Part-name substring filter and lineitem join fanout with smaller reads|
|DuckDB|Vortex|C28|reader|1.907|1.431|1521/1348|-5.0|Referer string conversion, regex and grouping|
|DuckDB|Vortex|T9|current Scandal|1.898|1.300|269/224|-0.0|Part-name substring filter and lineitem join fanout|
|DuckDB|Vortex|C28|current Scandal|1.823|1.392|1521/3171|-0.1|Referer string conversion, regex and grouping|
|DuckDB|Parquet|T9|reader|1.747|1.260|327/131|-0.8|Part-name substring filter and lineitem join fanout with smaller reads|
|DuckDB|Parquet|C6|current Scandal|1.585|1.030|215/198|-39.7|Small min/max scan startup and metadata handling|
|DuckDB|Parquet|T9|current Scandal|1.529|1.215|327/309|-1.6|Part-name substring filter and lineitem join fanout|
|DataFusion|Vortex|T11|reader|1.489|0.905|74/49|-6.3|Two partsupp aggregations on small inputs with smaller reads|
|DuckDB|Vortex|T21|current Scandal|1.481|1.606|244/301|-0.4|Repeated lineitem scans and semi/anti joins|
|DuckDB|Parquet|C41|current Scandal|1.432|1.079|238/238|-29.8|CounterID/date filtering before grouped projection|
|DuckDB|Parquet|C42|current Scandal|1.415|1.022|230/229|-30.1|CounterID/date filtering before grouped projection|
|DataFusion|Vortex|T11|current Scandal|1.404|1.147|74/71|+0.3|Two partsupp aggregations on small inputs|
|DuckDB|Vortex|T5|current Scandal|1.324|1.074|201/180|-0.0|Multiway join filters on lineitem and orders|
|DataFusion|Vortex|C28|current Scandal|1.323|1.177|1509/1788|-0.1|Referer string conversion, regex and grouping|
|DuckDB|Vortex|T22|reader|1.323|0.991|22/5|-0.0|Phone prefix filtering and anti-join with smaller reads|
|DataFusion|Vortex|T2|reader|1.321|0.817|80/66|-25.7|Small dimension scans and correlated supplier minimum|
|DuckDB|Parquet|C37|current Scandal|1.318|1.022|229/229|-31.1|CounterID/date filtering before grouped projection|
|DuckDB|Parquet|T4|reader|1.308|1.122|248/126|-0.9|Lineitem date comparison and existence join with smaller reads|
|DuckDB|Vortex|C36|current Scandal|1.303|1.701|145/152|-2.5|URL materialization and grouping after CounterID/date filtering|
|DataFusion|Vortex|C28|reader|1.293|1.172|1509/1372|-4.7|Referer string conversion, regex and grouping|
|DuckDB|Parquet|C40|current Scandal|1.292|0.982|236/245|-26.8|CounterID/date filtering before grouped projection|
|DuckDB|Parquet|T20|reader|1.268|1.096|337/122|-2.1|Partsupp and lineitem join filters and correlated aggregation with smaller reads|
|DuckDB|Parquet|C28|current Scandal|1.265|1.116|1098/1098|-0.3|Referer string conversion, regex and grouping|
|DuckDB|Parquet|C38|current Scandal|1.265|1.083|236/229|-14.5|CounterID/date filtering before grouped projection|
|DuckDB|Parquet|T21|current Scandal|1.252|1.073|611/470|-1.7|Repeated lineitem scans and semi/anti joins with smaller reads|
|DuckDB|Parquet|T12|reader|1.235|1.160|585/158|-1.8|Ship mode and date filters before join with smaller reads|
|DuckDB|Parquet|C36|current Scandal|1.235|1.011|229/229|-14.6|URL materialization and grouping after CounterID/date filtering|
|DataFusion|Vortex|T2|current Scandal|1.234|1.120|80/72|-0.8|Small dimension scans and correlated supplier minimum|
|DuckDB|Parquet|C28|reader|1.227|1.103|1098/1002|-0.6|Referer string conversion, regex and grouping|
|DuckDB|Vortex|T22|current Scandal|1.225|1.027|22/23|+0.0|Phone prefix filtering and anti-join|
|DuckDB|Vortex|C39|reader|1.217|1.192|144/174|-23.4|CounterID/date filtering before grouped projection|
|DuckDB|Vortex|C36|reader|1.205|1.507|145/157|-23.3|URL materialization and grouping after CounterID/date filtering|
|DataFusion|Vortex|T7|reader|1.205|1.014|163/65|-0.6|Nation joins and date filtering with smaller reads|
|DuckDB|Vortex|T21|reader|1.199|0.734|244/176|-17.4|Repeated lineitem scans and semi/anti joins with smaller reads|
|DataFusion|Vortex|C36|current Scandal|1.198|0.654|172/182|-0.0|URL materialization and grouping after CounterID/date filtering|
|DataFusion|Vortex|T9|current Scandal|1.197|1.065|271/281|+0.0|Part-name substring filter and lineitem join fanout|
|DuckDB|Vortex|T2|current Scandal|1.187|1.029|51/47|-0.9|Small dimension scans and correlated supplier minimum|
|DataFusion|Parquet|C41|reader|1.170|1.007|265/174|-74.5|CounterID/date filtering before grouped projection with smaller reads|
|DuckDB|Vortex|C6|current Scandal|1.166|0.251|109/109|-9.1|Small min/max scan startup and metadata handling|
|DataFusion|Vortex|T5|current Scandal|1.155|0.994|223/226|+0.0|Multiway join filters on lineitem and orders|
|DataFusion|Parquet|C42|reader|1.136|0.405|257/165|-74.7|CounterID/date filtering before grouped projection with smaller reads|
|DataFusion|Parquet|T9|current Scandal|1.135|1.038|555/331|-3.9|Part-name substring filter and lineitem join fanout with smaller reads|
|DuckDB|Vortex|C38|current Scandal|1.125|0.966|143/154|-2.5|CounterID/date filtering before grouped projection|
|DuckDB|Vortex|C42|current Scandal|1.120|1.013|129/135|-6.8|CounterID/date filtering before grouped projection|
|DuckDB|Parquet|T21|reader|1.116|0.787|611/416|-8.6|Repeated lineitem scans and semi/anti joins with smaller reads|
|DuckDB|Parquet|C29|reader|1.110|0.968|1097/1002|-13.3|Wide projection and string grouping|
|DataFusion|Parquet|C40|reader|1.105|0.884|263/174|-70.4|CounterID/date filtering before grouped projection with smaller reads|
|DuckDB|Parquet|T15|current Scandal|1.074|1.611|207/156|+1.8|Wall only, scheduling or wait variance|
|DataFusion|Parquet|T10|current Scandal|0.988|1.147|327/295|-8.1|Wall only, scheduling or wait variance|

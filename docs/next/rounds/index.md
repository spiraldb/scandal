# An index as evidence

[Public example](../../../crates/scandal-next/src/plan/index.rs) (doctested).
Offer an immutable conjunct on the file or row group. Its data object must
resolve to the same name and nonempty revision in the file scope. Positions
start at zero in that node, before deletes. Coverage minus candidates rejects,
exact candidates accept, and all other rows retain the ordinary test.
The caller guarantees completeness within coverage and the truth of exact
hits. Bind the sidecar to its own revision too. A service can own a numbered
object and answer a range request with the encoded result. Declare all inputs
in advance. The map picker charges the reads and initial CPU cost, then learns
the cost and fraction decided. Gather takes positions directly and needs no
new index interface.

## One unsorted column

32 warm Parquet files of 16,384 rows from [lookups](lookups.md). Select
the permuted i32 column by key and return row id and text. One host worker,
128 read slots. All runs check every id. Timings start with the bound plans,
query and sidecar recipes ready. The sorted file holds (key, local row)
pairs in file order, sorted within each file, with the first key per 2 KiB
block resident. Half offers it on files 0–15. Each Bloom uses 8 KiB and
two probes. Gather is given positions for free. Distant reads use a virtual
30 ms wait plus transfer at 100 MiB/s per stream. Raw runs and harness
are in the bench directory `index`.

CPU ms locally and elapsed ms at a distance. Cells give ms / MB / index
requests. The last column counts requests for sidecars that return every
row as a possible hit, in sorted / half / Bloom order.

|Keys|Place|Scan|Sorted|Half|Bloom|Gather|All-hit|
|---:|---|---|---|---|---|---|---|
|1|local|10.6/0.56/0|8.0/0.25/21|11.7/0.55/1|14.5/0.48/9|2.7/0.02/0|2/0/2|
|1|remote|40.3/1.06/0|40.1/1.06/0|39.3/1.06/0|39.3/1.06/0|30.9/0.02/0|0/0/0|
|100|local|38.2/1.05/0|57.3/4.39/36|60.0/2.60/19|56.3/1.07/3|33.0/0.50/0|5/4/3|
|100|remote|75.5/1.10/0|76.0/1.10/0|89.2/1.10/0|77.8/1.10/0|51.1/0.50/0|0/0/0|
|10000|local|45.2/1.10/0|51.1/4.52/30|72.5/2.69/14|71.0/1.12/3|44.0/0.55/0|3/2/3|
|10000|remote|97.2/1.10/0|92.0/1.10/0|88.6/1.10/0|96.8/1.10/0|60.4/0.55/0|0/0/0|

These are single runs. For one local key the sorted list cuts inflated pages
from 34 to 13. Seven paired runs give sorted/scan CPU 0.91 (0.76–1.01)
and Bloom/scan 0.89 (0.80–0.98). At a distance even one extra trip costs
more than reading the column. The picker skips every sidecar and the scan
takes one or two trips.

The sorted list can lose for many keys. Its exact answers save the column
test, but reading most blocks costs up to 4.52 MB including payload.
The experiment supplies zero initial CPU cost and learns from actual use.
An all-hit answer decides nothing. At 10,000 keys the paired CPU ratios
are 1.048 / 1.034 / 1.010. Even losing bids still declare inputs (up to
64 per file here), with 26,295 allocations for sorted against 23,040 for
scan. Matching the original bound expression avoids building membership
sets once per offer.

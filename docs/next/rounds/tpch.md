# TPC-H and ClickBench, eight workers

Plans first. On DataFusion T17 the same joins got different inputs.
Current Scandal kept the part filter and left AVG upstairs. Grouped
pushdown dropped the subscription, emitting 5.91M lineitem partials
instead of 6,090. Keep a live test on whole keys when its owner still
rechecks them. Never cut contributions within a group or below a limit.
T20's second lineitem fell from 910k to 433. With pushdown still on,
T17 V/P fell from 162/190 to 81/126 ms, T20 V from 66 to 56.

T10 instead built on 150k wide customers. Cost static predicates using
resident zones including unprojected fields. The orders estimate went
from 300k to 57,357 (57,069 actual), restoring CollectLeft and cutting
handoff from 322k to 214k. T4 benefited too. T13 had the same plan and
1.63M rows, no repeatable loss. DuckDB kept the same joins. Two customer
stretches left downstream workers idle. Cap host batches at a worker's
share of the input, respecting the host vector. DuckDB T22 V/P went
63/75 to 47/60, T10 110/150 to 91/134. The build barrier remains.

T12 rejudged all maps under the file lock at every arrival. Union just
the new proof until a filter changes. DuckDB V went 63 to 47.
P-C6 lacks both exact flags. Other groups attain the endpoints.
Share those witnesses independently across MIN and MAX, even for
timestamps. Reads fell from 660 to 227 on DuckDB, 704 to about 270 on
DataFusion. We still open all 100 footers and read unproved groups.

C39 exported 723k rows for 426k groups. A single unsplit reduction
took up to 88 ms. Charge extra merges by observed reduction, since
splitting singleton partials adds no rows. DuckDB V went 216 to 147.
C32 already skips local hashing, sending 99,997,497 singleton partials
for 99,997,493 groups. DuckDB still merges four states instead of three.
The directory extent bounds the number of contributors even with holes.
Use narrow sums only if every prefix fits. Peak RSS V/P fell 13.6/13.2
to 10.0/9.9 GB and time 6112/6098 to 5064/5415. Replacing FILTER with
nullable inputs did not pay. Switching to raw rows midstream would need
a different DuckDB merge contract.

Ohm, three alternating runs per isolated change, medians in ms.

## All 65, eight workers

New Ohm host builds and the supplied native Vortex control. One run,
two more for pairs over 10% apart. All 2,374 samples completed.
Hashes agreed across readers within each host and format.
Geometric mean time ratios, cursor over current Scandal for each suite
and over the fastest alternative per query for all 65.

| Host | Format | TPC-H | ClickBench | All vs best |
| --- | --- | ---: | ---: | ---: |
| DataFusion | Parquet | .94 | .44 | .84 |
| DataFusion | Vortex | .98 | .51 | .82 |
| DuckDB | Parquet | .96 | .84 | .96 |
| DuckDB | Vortex | 1.01 | .65 | .86 |

DataFusion T17 V/P was 89/118 ms against 94/135 current. DuckDB
V-T10 still cost 91 against 59 at 51 MB each, 306/279 CPU ms.
Both joins filter down to the same 37,967 customers. Splitting output
cannot parallelize the two tests on each input stretch. Against the
best alternative DuckDB C32 V/P was 4780/4839 against 3412/3447,
V-C39 147 against 124, DataFusion P-C6 56 against 45.

## Checks

Ohm passed 439 library and integration tests, 58 forced cursor, 25
core/list, 191 format/table including doctests, 46 DataFusion plus 160
shared, 384 serial DuckDB and 43 Loom with log checks. Four generators,
each configurable simulator host and generated execution passed 2,000
cases each. Existing ignores remain. Rebuilt missing shared artifacts
for doctests. The extra forced-cursor run of the older engine's
lent-prefix scaling test failed its first-step output assertion.
It passes under its default engine.

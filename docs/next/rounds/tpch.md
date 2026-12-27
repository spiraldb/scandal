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

# Projection and scaling after 00a3eec65

The earlier 139 MB was live allocation, including recycled Parquet scratch
buffers. The new merge still reproduced it. One DataFusion partition,
original SF1 lineitem Parquet, part keys 100001 through 100020, projecting
order key, extended price and comment, 562 rows. A temporary tagged allocator
recorded outstanding bytes allocated during page creation. In the same
instrumented binary, disabling recycling only at PageBuffer drop isolated
the owners. Counts vary with the schedule and pool reuse.

|Page allocations in bytes|After collect|After dropping results|
|---|---:|---:|
|Shared views, pool enabled|142691184|88105174|
|New projection, pool enabled|72378350|72378350|
|Shared views, recycling disabled|49431557|0|
|New projection, recycling disabled|0|0|

Ordinary projection was exporting dictionaries and string views after
filtering. Gather already detached them. At projection, keep the encoding
when its backing is cheaper than the materialized values. Otherwise use
the shared recursive gather copy and keep it only if smaller. Buffer
capacity is visible to Vortex, but repeated aliases may count more than
once and foreign owners may conceal capacity. Dense batch cuts still share.

The two-row contiguous regression first held 65,792 bytes for two integers.
It checks values and backing for primitives, strings, dictionaries and lists.
Both hosts checked filtered strings and lists against native results. The
allocator measurement is DataFusion only. The worker generator ran at 2,000
cases for the merge and projection. No full suites or clippy.

## Scaling

SF1 Vortex lineitem, three rounds, release Ohm, no LTO, 16 codegen units,
node 1 under quiet.sh. CPU ms at 1, 4, 8, 16 workers. The first run on
77eafd32d had these medians (load 29 at end).

|Host|Q1|Q6|Wide V|
|---|---|---|---|
|DataFusion|326 369 492 590|70 93 113 154|198 279 338 440|
|DuckDB|322 365 447 671|63 81 102 148| |

perf record cycles:u failed (paranoid 4). Separate SIGPROF runs sampled
the stack at 1 ms of process CPU. At each worker count the following are
percentages of samples with a read or allocator/free frame nearest the
interrupted PC. Shared-library PCs are attributed to their executable
caller where available. Samples include startup and coalesce under load,
so these are directional. DuckDB setup especially dilutes Q6.

|Host|Q1|Q6|Wide V|
|---|---|---|---|
|DataFusion|11 14 21 24|28 36 37 45|22 24 22 24|
|DuckDB|7 11 14 20|15 20 23 21| |

Identifiable lock, spin and wait frames occupied 0–3% at each count.
Inlined spinning and cache-line contention can be invisible. No evidence
to justify changing locks. DataFusion decoded 197, 127 and 404 pages
respectively at every count. Q1 partial rows grew from 92 to 196,
Q6 and V from 1 to 16. V read 94.46 MB throughout. Peak tracked V
memory rose from 16.5 to 137.5 MB. Hardware misses and memory bandwidth
could not be separated.

In a separate alternating run with getrusage (load 36 at end), child
minor faults in thousands and system CPU ms including startup were

|Host|Q1|Q6|Wide V|
|---|---|---|---|
|DataFusion|51/109 49/119 60/199 71/247|7/25 12/40 13/54 14/71|18/62 42/136 48/157 49/186|
|DuckDB|45/111 53/159 68/239 80/328|11/56 16/75 17/80 19/102| |

The benchmark runner's high glibc mmap and trim thresholds cut single
worker DataFusion Q1 from 51k to 9k faults and 331 to 244 CPU ms.
At 16 it still faulted 60k times and used 595 ms. DuckDB Q1 went
from 45k to 14k at one worker and 80k to 71k at 16. These are diagnostic
settings only. Changing process allocator policy belongs to the host.

For a fragmented selection, each scalar piece rebuilt a prefix of the
selection and discarded the earlier pieces. The alternating-row regression
made eight pieces before and one now. Leave parallelism across strips for
this case. Removing all scalar splits also reduced Q6 CPU but hurt wide V
at eight workers (334 to 372 ms). Dense and grouped inputs keep splitting.

Four alternating rounds, 77eafd32d and both changes together, median CPU
ms at 1, 4, 8, 16 workers (load 36). Answers matched within each host.

|Scan|Before|After|
|---|---|---|
|DataFusion Q1|405 505 596 631|400 517 590 640|
|DataFusion Q6|78 121 137 157|77 119 134 142|
|DuckDB Q1|374 495 620 655|373 500 598 659|
|DuckDB Q6|80 109 127 162|71 102 127 149|
|DataFusion wide V|230 370 391 445|231 397 426 460|

Q6 wall ms at 16 fell from 47 to 43 and 39 to 36 respectively.
No separate evidence against pinned handles. The pieces tests, aggregate
contracts and 2,000 worker cases passed. No full suites or clippy.

### Wide Vortex at 16 partitions

Replayed historical engines with the harden10 adapter, current dependencies
and compatibility edits for plan exports and the default memory limit.
The harden branch first took the change at 8ecb3c70e. In five alternating
rounds (load 31), 7af5a3a51, joined15 at 7b4c08943 and 8ecb3c70e used
404, 440 and 447 CPU ms with 38 reads. The rise was already visible
before the later key list and gather work. At eight the same builds took
347, 360 and 354 ms. A second run at 16 gave 445, 434 and 428 ms.

In five rounds isolating the two new changes (load 27), wide V used
360/360/354 ms at four workers, 390/423/411 at eight and 445/454/472
at 16 (merge, projection, both). Neither survivor compaction nor the
fragmented branch runs on this dense scalar query. The 16-worker increase
against the merge remains unexplained. These timings do not establish
performance parity.

Across 31 alternating pairs the merged engine cost more in 29, median
paired difference +26.7 ms. In the longest run (14 rounds, load 59)
the following medians all returned the same digest with 38 reads.

|Revision|CPU ms|Wall ms|Context switches|
|---|---:|---:|---:|
|7af5a3a51|421|107|868|
|a5d829b89|407|103|868|
|7f694a143|449|108|1204|
|7b4c08943|437|102|1179|
|8ecb3c70e|443|102|1181|

In 20 of 21 pairs 7f694a143 cost more than a5d829b89 (median
+41.4 ms, +320 switches, +3,499 minor faults). From 7b4c08943 to
8ecb3c70e the median paired change was only +4.8 ms.

Ten more rounds at 16 (load 56) placed the increase before the merge
itself. CPU ms were 401 at a5d829b89, 445 at 4c1629414 (the parent of
7f694a143 apart from documentation) and 443 at 7f694a143. Another ten
(load 48) gave 414 at a5d829b89, 400 at 9bfe1ee0b and 447 at 4c1629414.

Within that interval 042075b27 added conversion of run ends to a dictionary
before cutting batches. This materializes a code for each row even when
the consumer is an accumulator. Tested the specific change in the current
engine by disabling that conversion only for aggregates. Seven alternating
rounds on wide V (load 26–27), same answer and read count in each pair.

|Partitions|CPU ms|Wall ms|Context switches|Minor faults|
|---|---|---|---|---|
|1|238 → 231|232 → 224|43 → 48|17971 → 15474|
|8|413 → 385|100 → 99|759 → 543|48351 → 44861|
|16|449 → 406|109 → 95|1224 → 833|48573 → 46053|

Keep run ends for aggregates. The regression sends one encoded page through
a projection with eight batches and through a sum. Only the projection
prepares the page. This isolates the conversion in today's engine, without
claiming every historical timing difference was due to it.

### Final paired check

Four alternating rounds against 77eafd32d, CPU ms at 1, 4, 8, 16
workers (load 20 at end). All 160 answers matched within host and query.

|Scan|Before|After|Wall ms at 16|
|---|---|---|---|
|DataFusion Q1|401 424 551 649|390 437 545 651|104 → 100|
|DataFusion Q6|81 102 133 156|78 111 128 141|37 → 37|
|DuckDB Q1|372 402 571 688|358 400 563 682|92 → 90|
|DuckDB Q6|73 93 123 163|72 91 119 149|30 → 31|
|DataFusion wide V|240 332 380 449|218 322 377 413|93 → 90|

The Q6 gain at 16 is CPU, with little wall change. Q1 scaling remains
open. The final run passed the focused scheduler tests, 23 aggregate
contracts and the worker generator at 2,000 cases.

# Paying for another scan worker

At description and again with survivors in hand, a cut must advance the scan
by more than the CPU cost of dispatch and any extra assembly and host return.
Compare the greater of two times before and after the cut. One is divisible
row work over its lanes. The other is that work plus queued work over all
workers. Each queued task takes a seat. Description divides the workers among
all expected stretches in complete waves. Shared page tests are indivisible.

Row work starts at 1 ns per operation and dispatch at 1 µs until measured.
A new batch pays mean assembly time and a host return. Setup estimates the
first assembly (one dispatch if unresolved), assembly the first return.
Projection can also divide host work per row, initially one operation per
column. Charging a full return is conservative since it can include waiting.
Survivors, the host limit and observed grouping reduction estimate how
many batches are needed anyway. Moving these only costs dispatch.

## Where CPU goes

D and F denote DuckDB and DataFusion, V and P Vortex and Parquet. Each cell
gives stretches/pieces/batches/rows per batch and CPU ms for scan/assembly/rest.
Thread clocks surround scheduler polls and output assembly through enqueue.
The remainder includes the host, adapter and I/O. Four rotating runs, rounded
medians. T2 and T11 keep the same operator trees and join conditions across
builds, with 61 and 29 pages decoded on Vortex and 64 on Parquet T2.

| Query | ea340ea3c | c3d8bd9a7 | 26874f82d | 19b1ec73a |
|---|---|---|---|---|
|DVT2|19/19/19/316 19.1/3.5/62.4|46/46/46/132 40.6/9.4/73.9|45/103/103/58 39.8/10.9/76.5|30/100/100/60 22.1/7.1/71.5|
|DVT11|9/9/9/3564 10.8/3.5/40.7|18/18/18/1782 10.4/6.1/44.2|18/40/40/812 11.5/4.4/49.6|11/48/48/675 12.4/3.4/47.8|
|DVT19|13/13/13/62 50.9/5.9/63.0|20/20/20/40 53.7/6.8/62.1|20/54/54/15 56.7/7.3/67.1|20/54/54/15 56.0/7.2/65.9|
|DVT17|93/93/93/133 67.7/11.8/85.1|100/100/100/124 68.7/12.3/88.1|100/188/188/66 69.8/12.9/90.6|100/241/241/52 70.0/13.7/92.7|
|DVT16|9/9/9/16434 13.4/4.4/110.7|24/24/24/6040 24.5/6.6/120.4|24/56/56/2667 24.9/5.5/124.3|18/39/39/3795 15.2/5.1/124.7|
|DPT2|20/20/20/301 56.7/2.4/67.3|46/46/46/132 62.8/7.2/76.8|45/118/118/51 62.8/8.3/80.1|32/96/96/63 58.9/5.9/75.2|
|DPT20|60/70/70/24282 230.3/15.6/118.4|70/70/70/24282 233.7/16.8/117.9|71/164/164/10472 240.6/12.4/130.2|68/204/204/8373 237.7/14.9/129.8|
|DPC7|803/693/693/2 477.0/22.9/76.3|803/685/685/2 469.8/22.4/75.5|803/872/872/2 505.4/29.5/81.8|803/920/920/2 507.5/30.2/83.3|
|DPT12|62/62/62/969 224.6/6.5/76.3|66/66/66/917 226.0/7.4/74.3|65/160/160/377 234.2/7.9/80.4|62/194/194/311 231.0/8.8/81.9|
|FVC11|200/229/229/6243 250.5/275.4/566.2|200/200/200/7147 252.0/269.2/575.5|200/516/516/2788 267.4/320.6/595.8|200/727/727/1979 271.9/348.6/611.0|
|FVC22|372/358/358/19 1937.0/123.5/1551.2|372/334/334/21 1952.7/119.2/1623.1|372/676/676/10 2038.1/165.7/1694.9|372/812/812/8 1989.7/179.5/1754.8|

Vortex T2 splits early. Parquet T12 can produce 194 batches from the same
62 stretches. On T2, queue cover alone gave 102 batches, charging host returns
gave 50, and including setup and shared tests gave 27 in diagnostic runs.

DuckDB Vortex wall/CPU ms with neither cut, early only, late only and both
were 364/829, 345/920, 207/739 and 173/747 on C39. On SF1 Q8 they were
48/100, 52/101, 54/115 and 53/110. Q50 fell from 156/350 to 110/306.
The 99 SF1 queries averaged 0.984/0.920 CPU/wall relative to trunk on Vortex,
0.977/0.968 on Parquet. Three pairs per query, eight workers. Raw runs and
six-round checks of the losses are in bench/skew/cpu.

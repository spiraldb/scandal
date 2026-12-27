# Reusing footers and footer zones

The merge of 77eafd32d was clean. Both hosts use its file pins unchanged.
A store belongs to a DuckDB registration or a DataFusion table. DataFusion
can pass one across binds with `open_with_store` or `open_in_with_store`.
Keep one namespace, authorization policy and compatible format sessions per store.

A key names the object, its exact typed version, file extent, format marker,
result type and column. A plan embeds numbered spans, so changing its file
number misses. DuckDB also distinguishes connections and arguments. The
version comes from the reader, never from the object ordinal. An unvalidated
file can share work within the execution only. Shadowing the object list
disables the outer binding. No nested hashes or new reads for admission.

A scan or gather interns live slots weakly. A hit supplies the answer before
inputs, including to planning. A miss uses the ordinary range and maker slots.
Only completed values enter the store. Another execution can make the same
value independently. A keyed trailer copies its inputs away from the read
credit. Eviction drops the store reference outside the lock. Priority is the
last eviction score plus uses times estimated remake nanoseconds per byte
(link cost and timed parser work, format weight and entry size). The bound
is soft. Other owners can keep a plan, and allocation sizes are approximate.

Removed DuckDB's PlanCache, bind credit transfers, and the private zone cells
and catalog wrappers in Bound and NextTable. Host-specific scalar summaries
stay. Delete pages still have directory lifetime until the next step. A store
lock and linear victim search are untested at high contention.

## ClickBench

100 Parquet files, DataFusion with eight workers. Each pair starts with a
fresh table, including bind on the first run. The second query reuses that
table. The simulated store waits 30 ms per request including HEAD. Counts
are physical range reads and decimal MB, excluding HEAD. Times include host
work. Each cell gives reads / MB / process CPU ms / elapsed ms.
Medians of five alternating pairs in one quiet.sh session. C0, C6 and C2
returned one row and C23 ten. The benchmark counts rows. The host tests
check answers. Harness and raw results are under /mnt/nvme/sn/bench/sv
(shared.rs, race, lazy, report.py).

| Delay ms | Query | Run | 4a0eb9457 | cc265c41b |
|---:|---|---|---|---|
| 0 | C0 | first | 200 / 8.045 / 212.1 / 43 | 200 / 8.045 / 212.4 / 44 |
| 0 | C0 | repeat | 198 / 7.963 / 182.9 / 27 | 0 / 0.000 / 13.7 / 4 |
| 0 | C6 | first | 207 / 8.369 / 218.1 / 35 | 211 / 8.515 / 201.2 / 33 |
| 0 | C6 | repeat | 209 / 8.434 / 201.0 / 31 | 11 / 0.471 / 37.8 / 8 |
| 0 | C2 | first | 1784 / 92.358 / 1493.8 / 200 | 1784 / 92.358 / 1514.7 / 207 |
| 0 | C2 | repeat | 1782 / 92.276 / 1465.7 / 198 | 1584 / 84.313 / 1366.5 / 179 |
| 0 | C23 | first | 450 / 285.747 / 2071.1 / 321 | 402 / 287.878 / 2052.2 / 326 |
| 0 | C23 | repeat | 437 / 281.123 / 1841.0 / 279 | 211 / 273.682 / 1772.9 / 266 |
| 30 | C0 | first | 200 / 8.045 / 242.1 / 270 | 200 / 8.045 / 202.0 / 262 |
| 30 | C0 | repeat | 198 / 7.963 / 214.5 / 137 | 0 / 0.000 / 18.1 / 5 |
| 30 | C6 | first | 207 / 8.369 / 263.8 / 276 | 207 / 8.369 / 231.2 / 280 |
| 30 | C6 | repeat | 214 / 8.626 / 249.0 / 155 | 11 / 0.471 / 47.3 / 67 |
| 30 | C2 | first | 1784 / 92.358 / 1741.4 / 672 | 1784 / 92.358 / 1738.5 / 621 |
| 30 | C2 | repeat | 1782 / 92.276 / 1700.3 / 453 | 1584 / 84.313 / 1554.1 / 421 |
| 30 | C23 | first | 511 / 438.549 / 3051.6 / 1071 | 499 / 471.942 / 3143.7 / 1005 |
| 30 | C23 | repeat | 475 / 395.552 / 2672.7 / 936 | 208 / 333.002 / 2113.3 / 553 |

The first implementation spent 9.6% more CPU on local cold C0 in an
isolated comparison. Both formats now create zone recipes only for requested
columns. Parquet releases a trailer containing only metadata. This leaves
cold C0 within 1% on CPU. No cold CPU or time median rose by 5%. Cold remote
C23 read 7.6% more bytes at the median. Its top-k work varied from 329 to
497 MB before and 351 to 507 MB after. Byte parity there remains unproven.

The study overestimated the C0 saving in bytes. The 99 repeated footers
were 7.96 MB. C6 also needed fewer data reads than predicted. DuckDB's
two-file Parquet and Vortex probes each made 2, 0 and 1 reads on first bind,
unchanged rebind and rewrite of the second file. Timings above cover
DataFusion on Parquet only.

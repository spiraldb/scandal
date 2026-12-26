# Scalar aggregate parallelism

The lattice kept the file suffix until the partial closed. At Concat an
unanswered SUM still has a reduction candidate. COUNT with a filter keeps
its zone tables. Either blocked the adjacent group cut, and scalars also
skip interior division and the pre-emit cut. Q6 had four tables in DF.
During a read, everyone could park. A landing made one region runnable.
Gate::finish selected a seat, Bank::wake reached Tokio Notify or DuckDB's
epoch waiters, and one caller resumed it. Peers found the queues empty.
Partial batches did reach both hosts. Neither final merging nor lost wakes
limited work. With spare workers the planner now cuts at natural ends,
sharing tables and partitioning selections unless prior coverage is live.
C3 exposed a nested boundary. A live cut keeps the path on both sides,
so the last group retires its file before the parent continues.

SF1 Q6, 8, separate instrumented passes. Job turns / issue / idle / wake
bits taken / partials by core seat (borrowed across host tasks). Dash means
all zero. Maximum simultaneous region owners went from 1 to 8 in each.

| Seat | DF before | DF fixed | Duck before | Duck fixed |
|---|---|---|---|---|
| 0 |124/103/1008/212/13|66/40/50/29/12|116/87/1106/218/18|77/26/50/35/14|
| 1 |153/123/1140/241/10|57/42/83/41/7|144/95/1332/249/10|58/42/66/35/8|
| 2 |142/111/1121/218/24|64/27/53/32/9|107/80/1177/186/16|77/37/85/44/14|
| 3 |87/105/933/163/12|115/48/84/40/20|83/140/1450/208/12|62/42/128/55/8|
| 4 |–|78/39/148/49/16|72/43/825/105/13|72/22/101/45/26|
| 5 |–|78/22/44/28/16|–|110/50/98/57/25|
| 6 |–|81/22/50/32/16|–|79/21/66/36/11|
| 7 |–|36/32/59/28/3|–|86/56/119/66/18|

Scalar tests used Serial. Parallel correctness tolerated rotating one
region through many workers. Even joined3's Parquet sum showed 553 ms
wall / 555 CPU at 8. The regression drives four workers by wake bits
and requires multiple makers between read waves. It failed before.

# Scalar aggregate parallelism

Q6 had eight DataFusion partitions. At Concat, even an unanswered SUM
candidate or a retained filter zone table (four for Q6) blocked the next
group. Scalar reductions also skip interior division and the pre-emit cut.
Until a partial closed, its worker held the file suffix. During a read all
could park. A landing made one region runnable. `Gate::finish` picked a seat.
`Bank::wake` reached Tokio Notify or DuckDB epoch waiters. One caller resumed
and peers found empty queues. Both hosts received partials throughout.
With spare workers the planner now shares zone tables across disjoint groups
unless a prior answer still covers rows ahead. C3 exposed a nested boundary.
A live cut retains the file path, so it must fall strictly inside that file.

SF1 Q6 at 8, separate traces. Job turns / other `Did` / idle / wake bits taken /
partials by core seat borrowed across host tasks. Dashes mean zero.
Peak simultaneous region owners rose from one to eight in each host.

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

Scalar tests used `Serial`. Checking answers allowed workers to take turns on
one region. Even joined3 recorded 553 wall / 555 CPU ms for Parquet sum at 8.
The four-worker test requires two producers between read waves. It failed before.
591 library tests passed, one ignored. After the file fix, 262 lattice tests
and 6,250 generated variants passed. Both DF serial files matched at 1 and 8.

Ohm 1.100.0-18 release, defaults and LTO off, 16 units. Medians of three warm
pairs in quiet.sh on 16 threads. Compare only within cells. All answers matched.
DF compare includes planning. DuckDB used a temporary native_suites view driver.
DF J compared sorted integers. String checks gave 431 → 452 ms at 8, 416 → 421 at 32.
Parquet SF1 except SF30 and 100-file C3. J filtered rows, G filtered count,
A price sum, H line number sum. Wall ms / CPU ms / syscr / decimal MB.

| Query, workers | DataFusion present → owner | DuckDB present → owner |
|---|---|---|
| QJ 8 | 19/109/139/6 → 17/95/99/6 | 19/114/137/6 → 19/116/123/6 |
| QJ 32 | 14/137/179/6 → 17/126/175/6 | 20/197/166/6 → 23/181/131/6 |
| QG 8 | 17/107/207/14 → 107/610/271/14 | 15/89/239/14 → 111/696/272/14 |
| QG 32 | 16/158/345/14 → 90/961/363/14 | 18/180/361/14 → 107/1077/329/14 |
| QA 8 | 25/180/51/32 → 36/211/77/32 | 29/193/49/32 → 40/242/69/32 |
| QA 32 | 25/250/51/32 → 41/347/131/32 | 22/265/49/32 → 38/387/127/32 |
| Q6 8 | 53/386/300/48 → 190/1259/486/48 | 44/316/294/48 → 183/1215/479/48 |
| Q6 32 | 46/549/376/48 → 172/2036/616/48 | 43/506/336/48 → 194/2240/567/48 |
| Q1 8 | 83/603/147/52 → 241/1578/212/52 | 77/532/144/52 → 230/1421/212/52 |
| Q1 32 | 69/795/190/52 → 182/2391/328/52 | 65/829/168/52 → 165/2158/249/52 |
| C3 8 | 243/1177/1785/92 → 341/1641/1785/92 | 201/977/1768/92 → 283/1541/1768/92 |
| C3 32 | 200/1407/1785/92 → 261/1985/1785/92 | 176/1392/1768/92 → 249/1896/1768/92 |
| SF30 QA 8 | 635/5161/1467/968 → 955/5628/1601/968 | 599/4691/1465/965 → 898/6186/1601/965 |
| SF30 QA 32 | 516/7682/1467/968 → 570/7915/1657/968 | 515/7872/1465/965 → 602/8464/1659/965 |
| SF30 QH 8 | 185/1196/1467/36 → 295/1443/1571/36 | 138/1009/1465/33 → 276/1671/1613/33 |
| SF30 QH 32 | 127/1457/1467/36 → 208/1926/1613/36 | 111/1505/1465/33 → 244/2317/1681/33 |

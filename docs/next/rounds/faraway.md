# DataFusion over a distant object store

Joined26 (45d324bfe), eight partitions and eight Tokio workers. One cold
process per cell, including schema discovery and planning. SF1 and the
Top-N 10M hits file, SQL from benchmarks/arms/run.py. The same
ThrottledObjectStore wraps LocalFileSystem for all three providers.
Current Scandal uses try_from_object_store, the cursor uses open_in,
and DataFusion uses ListingTable (Vortex V1) or read_parquet.
Each HEAD and GET sleeps 30 ms. GETs share 100 MiB/s and a 3 MiB
token bucket. Trace and reproduction scripts in /mnt/nvme/sn/bench/faraway
(build, run, stats). No network traffic.

## Reading the trace

All 48 baseline answers agreed within query, across formats and readers.
The four checks after the change agreed too. Request counts and bytes
reconcile with the store counters. Timings are single observations.

The table uses ms, process CPU, total requests R including H HEADs,
GET bytes, mean outstanding over query wall (sum of lifetimes divided
by wall), idle from query start through last completion (complement
of the union of lifetimes), and tail after last completion. A dropped
future ends its lifetime at cancellation.

D is the minimum visible discovery chain for one file through first
data. Count a HEAD when needed, initial footer GET, extension if
needed, another HEAD at execution for df, then one data GET. ClickBench
needs an extension on all arms. Parquet lineitem needs one on cursor.
Floor = 30 D + bytes / 104857.6, x = wall / floor. Serial adds the
other tables' registration requests, which compare awaits one at a
time even though the schemas are independent. These estimates exclude
optional indexes, query plan barriers and CPU. They are reference
times, not strict bounds given the burst and overlapping transfers.
The trace cannot establish every semantic dependency.

Base is joined26. Suffix is the changed cursor. p means Parquet, v Vortex,
old current Scandal and df the host reader.

```text
run                  wall   CPU    R  H      bytes  mean idle tail D floor   x serial
base.C21.p.cursor    1587  2404  166  1  148657741  41.1   29   25  4  1538 1.03  1538
base.C21.p.df        1846  2536  236  2  151062800   5.0   22   22  5  1591 1.16  1591
base.C21.p.old       1551  2670  175  0  150130839  17.8   44   21  3  1522 1.02  1522
base.C21.v.cursor    2048   801  257  1  198139860  47.6   25    7  4  2010 1.02  2010
base.C21.v.df        2202  1668  232  2  207145212  91.8   27   42  5  2125 1.04  2125
base.C21.v.old       2044   922  269  0  199583904  17.8   35   10  3  1993 1.03  1993
base.C23.p.cursor    2314  3193  222  1  228318235  22.7   40    9  4  2297 1.01  2297
base.C23.p.df        4567  4744  199  2  423905897   6.4  204   23  5  4193 1.09  4193
base.C23.p.old       4778  5079  276  0  477342347  31.6   47  123  3  4642 1.03  4642
base.C23.v.cursor    3463  1358  769  1  344411096  94.5   31   20  4  3405 1.02  3405
base.C23.v.df       11665  7880   85  2 1159937300  39.5   86  266  5 11212 1.04 11212
base.C23.v.old       9791  4255 3372  0 1014645256  80.9   30   22  3  9766 1.00  9766
base.C33.p.cursor    1416  6735   85  1  126362696  25.6   32   85  4  1325 1.07  1325
base.C33.p.df        1712  7097   86  2  126886976   2.7   56  262  5  1360 1.26  1360
base.C33.p.old       1423  6619   84  0  126624832   6.1   47  111  3  1298 1.10  1298
base.C33.v.cursor    1809  4213  232  1  172033984  35.9   19   55  4  1761 1.03  1761
base.C33.v.df        2201  6741  216  2  178078860  84.4   22  343  5  1848 1.19  1848
base.C33.v.old       1816  4541  224  0  172034012  20.3   27   84  3  1731 1.05  1731
base.C41.p.cursor     322   114   30  1    4939519   3.0   24    6  4   167 1.92   167
base.C41.p.df        1933   147   58  2    5465292   0.9   92    7  5   202 9.57   202
base.C41.p.old        221   132   31  0    5201749   4.5   50   10  3   140 1.58   140
base.C41.v.cursor     394   120   45  1    6364116   3.7   29    6  4   181 2.18   181
base.C41.v.df         491   130   22  2    6364808   1.5   34    9  5   211 2.33   211
base.C41.v.old        325   115   21  0    6364732   2.4   35    9  3   151 2.16   151
base.T14.p.cursor     956   836  232  2   70341547  25.6   46    5  4   791 1.21   851
base.T14.p.df        1148   732  108  4   88247372   5.3   40   13  4   962 1.19  1022
base.T14.p.old        845   672  123  0   73039255  23.0   44   15  2   757 1.12   787
base.T14.v.cursor     645   241   53  2   43878320   7.5   32    6  3   508 1.27   568
base.T14.v.df         705   270   29  4   45060970   5.3   46    9  4   550 1.28   610
base.T14.v.old        575   240  122  0   45664716  26.1   36   13  2   495 1.16   525
base.T3.p.cursor     1109   884  237  3   65792828  13.5   67    8  4   747 1.48   867
base.T3.p.df         1298   907  199  6   67133432   4.9   61    9  4   760 1.71   880
base.T3.p.old         891   891  157  0   70041037  11.1   62   13  2   728 1.22   788
base.T3.v.cursor      794   398  114  3   49836192   7.9   42    5  3   565 1.41   685
base.T3.v.df          964   455   39  6   50233117   3.7   72   12  4   599 1.61   719
base.T3.v.old         656   494  154  0   50886148  23.3   43    6  2   545 1.20   605
base.T6.p.cursor      612   533  225  1   48158712  23.0   18    6  4   579 1.06   579
base.T6.p.df         1129  1032  199  2   48581835   5.6   35   11  4   583 1.94   583
base.T6.p.old         563   539   86  0   52415736  16.5   25    8  2   560 1.01   560
base.T6.v.cursor      444   179   86  1   34602124   9.2   22    3  3   420 1.06   420
base.T6.v.df          587   245   27  2   37358727   2.5   27    4  4   476 1.23   476
base.T6.v.old         387   226   99  0   34798480  21.8   21    3  2   392 0.99   392
base.T9.p.cursor     1485  2007  249  6  100859855  14.4   67   19  4  1082 1.37  1382
base.T9.p.df         1877  2579  253 12  104944626   4.4   90   29  4  1121 1.67  1421
base.T9.p.old        1304  1737  105  0  104281068   6.1   81   31  2  1055 1.24  1205
base.T9.v.cursor     1251  1550  249  6   71361240  14.6   84   31  3   771 1.62  1071
base.T9.v.df         1332  1277   57 12   76657279   7.2  107   39  4   851 1.57  1151
base.T9.v.old         997  1426  246  0   73385604  29.0   90   22  2   760 1.31   910
suffix.C41.p.cursor   304   125   30  0    4939566   3.2   34    5  3   137 2.22   137
suffix.C41.v.cursor   380   131   42  0    6364096   3.6   35    7  3   151 2.52   151
suffix.T9.p.cursor   1312  2122  249  0  100859639  16.6   54   31  3  1052 1.25  1202
suffix.T9.v.cursor   1095  1497  265  0   71361156  20.1   98   22  2   741 1.48   891
```

## What waited

* T9 had the largest absolute excess. Six HEADs served only to size
  and pin six trailers. The last schema landed at 392/424 ms (Vortex/
  Parquet), against 209/206 for old. Both formats already require the
  same suffix. Request it directly for the first object on cold bind,
  check the returned range, pin its metadata, and supply its bytes to
  Load. If the store may have a parsed footer, keep HEAD to validate
  without buying bytes. Later objects remain lazy. No price change.
* The six-table empty bind (pair script, ab.py -w 8, three rounds)
  took 12 requests down to six. Base/suffix wall 1.65 and CPU 1.16.
  Direct T9 reached its last schema at 200/231 ms and saved 156/173 ms
  overall. The remaining serial registration costs 150 ms versus
  parallel binds. The harness owns this. First lineitem scan GETs
  started at 391/445 ms after the change, after other join inputs.
  Vortex started with 2,612 and 295,076 bytes, followed by another round at 426 ms.
  The trace alone cannot separate join execution from filter pricing.
* T3 paid six/seven setup round trips against three. Customer began
  at 210/245 ms, orders 277/317, lineitem 395/553 against old 258/322.
  Parquet customer first took two small reads (51 KiB together), then
  another pair. T14 finished lineitem at 565/866 ms and still needed
  two rounds on part ending at 640/951. These are phased scans.
* T6 paid one extra setup round on Vortex and two on Parquet. On
  Parquet the first eight scan GETs totalled 422 KiB. Old already
  asked for 6.45 MiB in 33. C21 was within 3% of both old and the
  floor, with the extra HEAD costing one round. C23 and C33 beat both
  readers. C33 spent 55/85 ms after the last response.
* C41 remains latency limited. Vortex fetched 19,916 bytes at 120 ms,
  then 28 small reads in three rounds starting at 155, 188 and 221 ms.
  Several adjacent 80-byte ranges arrived in separate rounds. Old
  requested 4,428 bytes together at offset 1029283256. Parquet asked
  for six ranges totalling 14 KiB, then six totalling 34 KiB before
  requesting 2.16 MiB. Old opened with 20 ranges totalling 2.51 MiB
  after discovery. Fewer bytes bought more waits. The host Parquet
  reader issued 58 requests with mean concurrency below one, including
  successive 47-byte reads. Nothing here proves that buying the next
  optional column earlier is worthwhile across selectivities.

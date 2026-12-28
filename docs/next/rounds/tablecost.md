# Table scans in DataFusion

TPC-H SF1, eight workers. The Iceberg snapshot references the same Parquet files
as the plain scan. The position file and Puffin blob each remove positions
99, 199, … from lineitem (60,012 rows). Lance v2.1 uses the same input order.
The lookup asks for all fields of order 32.

The benchmark binds table plans to NextTable with a temporary local file list.
The public adapter opens plain Parquet or Vortex. Lance's own provider uses
DataFusion 54, the other arms use 56. Fixtures and driver live under
`/mnt/nvme/sn/bench/tables`.

Finding 16 is partly applicable. Iceberg builds lazy groups after footer binding
even though their row ends are known. Its directory above them still has holes.
Lance fragment plans can wrap deletes and own footer dependencies, so replacing
every lazy child by a group would lose information. None of the six queries
is an unfiltered count or a plain LIMIT that can stop on a dense prefix.

## Single runs before repair

Each cell gives wall ms / process CPU ms / read calls / decimal MB / planning ms.
Planning includes registration through physical planning. Reads are process-wide
Linux syscr and rchar deltas including metadata, with the counter read removed.
All 60 completed answers agree within their deletion cohort. Current Scandal
rejects Parquet position deletes in ResolvedSnapshot::resolve. The deleted
queries use the original plain file as a work baseline only.

| Provider | T1 | T6 | T3 | T9 | T14 | Lookup |
|---|---|---|---|---|---|---|
| Plain Next | 220/798/133/52.3/22 | 128/417/247/48.2/13 | 243/824/245/65.8/22 | 597/1992/347/100.9/32 | 146/635/186/70.4/21 | 27/45/32/2.9/12 |
| Iceberg Next | 297/1611/137/52.3/19 | 72/364/247/48.2/16 | 160/846/259/65.8/21 | 379/2175/390/100.9/26 | 147/689/184/74.7/13 | 57/77/54/1.5/15 |
| Iceberg current | 341/1198/95/52.8/16 | 221/533/135/60.9/17 | 324/887/197/75.6/24 | 539/1707/169/116.1/28 | 252/888/155/79.3/18 | 39/44/34/3.8/15 |
| Position Next | 264/1626/142/53.0/20 | 80/401/252/48.8/16 | 169/885/266/66.4/19 | 348/1932/331/101.5/23 | 142/639/190/74.9/16 | 56/82/55/2.5/20 |
| Puffin Next | 239/1585/140/52.5/18 | 73/390/252/48.3/16 | 174/841/262/65.9/14 | 370/1850/329/101.0/24 | 113/604/179/76.9/14 | 40/65/56/1.7/10 |
| Puffin current | 403/1892/97/52.9/21 | 263/566/137/58.7/16 | 313/907/200/72.9/21 | 574/1769/162/105.6/29 | 196/784/147/74.7/21 | 40/47/35/3.0/17 |
| Lance Next | 618/2247/74/178.2/18 | 203/394/78/114.7/15 | 291/584/97/134.3/22 | 539/1298/151/168.3/26 | 177/440/77/124.3/14 | 68/204/55/61.3/11 |
| Lance native | 972/2776/2395/178.4/16 | 494/769/554/113.0/11 | 763/1446/902/134.2/19 | 659/1536/254/168.1/22 | 263/616/2528/113.3/15 | 189/398/120/72.1/8 |
| Lance deleted Next | 642/2252/64/178.3/19 | 201/425/79/114.8/12 | 278/577/97/134.4/14 | 547/1361/152/168.5/19 | 187/434/89/124.5/20 | 65/255/57/61.4/11 |
| Lance deleted native | 1705/4532/2358/182.3/16 | 895/1226/575/113.0/10 | 1342/2881/907/135.9/24 | 992/2170/256/168.2/25 | 586/1076/2553/113.3/17 | 588/876/122/72.2/10 |

## What changed

On T1 the plain file emitted grouped states. Both tables instead exported six
columns to a projection and partial aggregate in DataFusion. Iceberg read the
same 52.34 MB. Of 1,464 SIGPROF samples, 112 fell in to_arrow_decimal128,
214 in two Arrow decimal unary loops and 170 in two DataFusion group-key
builders. Plain Parquet spent 66 of 825 in the fused column fill. Zstd sequence
decode took 153 vs 180. The point query also lost, with 54 vs 32 read calls
despite half the bytes. Its plan stayed a scan and sort. Of 84 samples, 7 in
libc were under Scheduler::describe. That smaller loss remains open.

The decimal merge overflow proof needs an upper bound. Requiring an exact
dense count disabled it. Iceberg now supplies the sum of manifest file rows
before deletes, verified against footers as they open. Lance already has a
tight address range for known fragment sizes. The bound proves no offset,
live count or ordering. No delete counting or scheduling changed.

With `python3 ../../ab.py -w 8 -- ./before I0 T1 -- ./after I0 T1` CPU was
0.499× (0.491–0.509), wall 0.649×. The same check on the scalar T6 path gave
0.959× CPU and 0.960× wall. All five table scans now emit T1 partials.
T1, T6 and T14 matched the prior answers on all five. Single T1 CPU ms
fell from 1611 to 792 on Iceberg, 1626 to 824 with positions, 1585 to 808
with Puffin, 2247 to 1639 on Lance and 2252 to 1589 with Lance deletions.

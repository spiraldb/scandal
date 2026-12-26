# Joined3

9f51acf9 merges e22ce0a6 into 4af3840f. Both latency cases in pricing now take
each read. 0058db3f adds 83d70334. A racing judge keeps the ledger locked
from recording a landing through delivery of the taken read.

The physical read sets the charge. Each pin determines who gets the answer.
Keep 9409f4c3's sibling notification across Enter and Slots. Two siblings
can share even a padded submission. A failed landing follows the linked
pieces, removes each immediately and answers every existing pin. A retry
can bind before those pins drop. A separate flight in the gap keeps its own
answer. The joined evidence test checks counts and both wakes. 6daaa1e7
checks the intervening flight and retry before release.

The judge passed seeds 917030000–917032999 in parallel at 2, 8 and 32.
All 38 recorded cases passed Scan, Stepped and parallel at each width.
872316101, 872392007, 872317984 and 2002289 passed another 100 parallel
runs each at 32. generated_cases passed 6,250 variants of 2,000 seeds,
none skipped. Core and planner Loom passed 8 and 17 with CI log checks.
The interpreter passed 20,000 seeds each with and without PAGES.
The count runs compared LIKE and hits 1% values in order and combined
all seven sums. Full checked the row count only (4,000,000).

## Warm scans

P/B/J are present, e650e7e4 and 0058db3f. Each cell is a median.
Ohm 1.100.0-18, defaults and LTO off, 16 units. quiet.sh on node 1
(16 hardware threads), two readers, 128 slots, 1 GiB. Five alternating
release runs for wall and process CPU. Three separate alternating runs
with counts and temporary gate timers, acquisition to just before unlock.
Hold is total ms per scan. P has no such gate or bank. MB are decimal.
P uses its scan peak, with counts pooled across 12 controls. Footers were open.

Parquet/Vortex LIKE use SF30/SF10. Sum uses SF1 and seven scalar sums
over fields 0–6. Hits 1% uses 100 files and full uses the first four.

| Format, query | Workers | Wall ms P/B/J | CPU ms P/B/J | Reads P/B/J | Bytes P/B/J | Hold B/J | Entries B/J | Peak MB P/B/J |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Parquet LIKE | 8 | 275.4/365.2/331.7 | 2281/2614/2521 | 3148/3054/3064 | 101239560/101236723/101237633 | 148.4/94.4 | 22097/17731 | 3.4/15.2/14.7 |
| Parquet LIKE | 32 | 222.2/384.8/310.3 | 3035/3252/3192 | 3346.5/3124/3152 | 101255999/101243219/101245851 | 195.4/123.2 | 21468/17437 | 12.9/37.9/49.5 |
| Parquet sum | 8 | 112.1/788.7/717.3 | 872/790/720 | 49/309/91 | 86693751/86698113/86698097 | 13.4/7.6 | 2948/1169 | 61.1/141.0/141.0 |
| Parquet sum | 32 | 113.0/774.6/718.3 | 1140/777/722 | 49/308/91 | 86693751/86698113/86698097 | 14.3/7.7 | 2990/1217 | 119.5/40.4/41.6 |
| Vortex LIKE | 8 | 49.0/95.0/309.0 | 351/430/359 | 331/346/346 | 45047336/45047276/45047276 | 15.0/1.9 | 3711/291 | 3.5/47.3/135.5 |
| Vortex LIKE | 32 | 42.8/58.2/220.4 | 488/491/421 | 324.5/343/346 | 45047362/45047288/45047276 | 13.5/8.9 | 2993/2152 | 11.6/42.2/78.8 |
| Vortex sum | 8 | 26.0/536.7/557.5 | 207/576/601 | 266/267/207 | 62166856/62167788/62178704 | 36.0/41.3 | 5262/4931 | 17.1/217.8/217.8 |
| Vortex sum | 32 | 30.3/532.6/563.3 | 284/572/604 | 266/269/271 | 62166856/62174044/62178268 | 36.5/44.0 | 5330/5002 | 47.4/217.8/217.8 |
| Parquet hits 1% | 8 | 209.9/286.2/304.1 | 1996/2235/2243 | 1800/1800/1800 | 879092239/879092239/879092239 | 84.2/58.9 | 16545/13944 | 43.2/666.1/614.7 |
| Parquet hits 1% | 32 | 221.4/326.7/300.4 | 2467/2481/2391 | 1800/1800/1800 | 879092239/879092239/879092239 | 95.8/69.8 | 19195/15435 | 107.2/510.6/504.1 |
| Parquet hits full | 8 | 723.9/720.9/703.7 | 5784/4460/4412 | 118/36/39 | 709408349/709408349/709408349 | 20.9/13.0 | 1425/473 | 758.6/1198.5/1225.2 |
| Parquet hits full | 32 | 610.6/756.5/668.3 | 7339/4506/4802 | 118/37/36 | 709408349/709408349/709408349 | 22.4/12.9 | 3247/514 | 882.9/1249.2/1373.5 |
| Vortex hits 1% | 8 | 225.9/312.8/233.7 | 956/1125/886 | 481.5/972/1227 | 851717088/857797160/851714108 | 38.5/22.9 | 8519/6763 | 126.0/1061.2/495.5 |
| Vortex hits 1% | 32 | 244.7/341.0/247.1 | 1204/1209/1001 | 481.5/999/1226 | 851717088/851714868/851714104 | 40.3/29.9 | 8420/7478 | 384.3/1055.3/503.4 |
| Vortex hits full | 8 | 217.2/279.6/262.5 | 1036/1174/1103 | 1319.5/1826/2292 | 558026940/554576024/554573656 | 113.2/76.7 | 9062/8845 | 299.6/993.0/1066.4 |
| Vortex hits full | 32 | 247.7/360.0/468.6 | 1256/1469/1834 | 1291.5/1998/2405 | 558137628/554640268/554572944 | 175.1/224.6 | 14025/22271 | 559.1/1043.5/1073.7 |

## Regressions against the better merge parent per metric

A is 9f51acf9 and L is 83d70334. Controls change one decision in a
disposable build. All timing comparisons use pairs from the same session.

* Vortex LIKE wall rose 229%/275% against L. c71149be starts whole.
  Fewer boundaries saved CPU but starved workers. Restoring only the old
  boundary took J from 299/145 to 85/50 ms and 14 to 194 batches at 8.
  Peak rose 185%/47%. The 8-worker control restored 47 MB from 135.
  At 32 the peak varied with splitting and the excess did not repeat.
* Parquet wall and CPU stayed within 5% or improved. LIKE peaks (+6/+18%),
  full reads at 8 (+5.4%) and full peak at 32 (+10%) were within 3% in
  five fresh pairs. Full took 37 reads at 8 for each version.

# Joined3

9f51acf9 merges e22ce0a6 into 4af3840f, retaining both latency tests.
0058db3f adds 83d70334. Only Read::take allows completion. The judge
locks through delivery. Charge padding once, notify only linked pins.
Keep 9409f4c3's sibling wake across Enter and Slots. 14a4bd86 checks both
wakes and physical counts. Failure detaches immediately. 6daaa1e7 retries
before release and checks a separate flight in the gap still succeeds.

Parquet OR seeds 21, 23 and 35 stalled. In 8d9cc2e5, without a possible
entry verdict, codes could finish first and leave no dictionary size wake.
4907779b subscribes to that answer while still opening codes. The new
16-row codes-first replay repeated one choice 10,000 times before the fix.

Judge passed 3,000 parallel seeds from 917030000 at 2/8/32, plus 38 replays on all three drivers at each width.
generated_cases passed 6,250 variants of 2,000 seeds. The interpreter passed 20,000 each with and without PAGES.
All 33 Loom models passed CI log checks (8 core, 17 planner, 8 scandal).
Both engines passed DataFusion (26), DuckDB next:: (7) and device (9).

P/B/J are present, e650e7e4 and 0058db3f.
SF1 Parquet Q1 via DataFusion, three release runs at each width, all four
rows matched native. At 8/32, P medians were 143/169 reads (prior 135/203).
J took 210–236/221–253, medians 233/247, down from 520–522/554–562.

## Warm scan medians
Ohm 1.100.0-18, defaults and LTO off, 16 units. quiet.sh, node 1, 16 threads.
Two readers, 128 slots, 1 GiB. Five alternating release runs for wall and
process CPU, three for counts and gate hold (total ms acquired to unlock).
P has no such gate or bank. P counts pool 12 controls and use scan peak.
MB are decimal. Open footers. Temporary timers only.

Parquet/Vortex LIKE use SF30/SF10. Sum uses SF1 and seven scalar sums
over fields 0–6. Hits 1% uses 100 files and full uses the first four.
Counts checked ordered values, combined sums and for full just 4M rows.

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

A is 9f51acf9 and L is 83d70334. Controls below used disposable builds of 0058db3f paired within one session.

* Vortex LIKE wall rose 229%/275% against L. c71149be starts whole.
  Fewer boundaries saved CPU but starved workers. Restoring only the old
  boundary took J from 299/145 to 85/50 ms and 14 to 194 batches at 8.
  Peak rose 185%/47%. The 8-worker control restored 47 MB from 135.
  At 32 the peak varied with splitting and the excess did not repeat.
* Parquet wall and CPU stayed within 5% or improved. LIKE peaks (+6/+18%),
  full reads at 8 (+5.4%) and full peak at 32 (+10%) were within 3% in
  five fresh pairs. Full took 37 reads at 8 for each version.
* Vortex sum vs A took 8.6/7.6% more wall, 8.9/7.2% more CPU and 13/19%
  more gate time. Adding f92b2e3a alone to A raised wall from 476/496
  to 543/522 ms. Local binding saved no batches here (733 throughout).
* Vortex full at 32 vs L cost 43% wall, 28% CPU, 57% hold and 46% entries.
  cbc65dcb minimizes crossings at each cut. That made more cuts overall.
  Restoring only the old choice gave 69 batches from 120, 342 ms from 405.
* Vortex full peak rose 12/16%. At 8 repeats varied (+4 to +13%). At 32 the
  old cut lowered peak from 1074 to 996 MB and entries from 21998 to 16507.
* Vortex hits reads rose 24/20% at 1% and 21/19% full vs L. f47cdea0
  excludes queue time from link samples. Undoing just this commit took
  1228 to 744 (1%, 8) and 2419 to 2065 (full, 32) with similar bytes.
  Parquet 1% entries at 8 rose 7% vs L. In the same control L, undo and J
  had 13074, 13323 and 13721. The excess shrank below 5% on repeat.

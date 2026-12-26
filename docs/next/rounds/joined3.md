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
Core, scandal-next, Parquet, Vortex, Lance, DuckDB and Tokio passed with join-counts.
All 33 Loom models passed CI log checks (8 core, 17 planner, 8 scandal).
Both engines passed DataFusion (26), DuckDB next:: (7) and device (9).
DuckDB format tests needed DUCKDB_BIN=/tmp/duckdb-cli/duckdb on rerun.

P/B/J are present, e650e7e4 and 4907779b.
SF1 Parquet Q1 via DataFusion, three release runs at each width, all four
rows matched native. At 8/32, P medians were 142/205 reads (prior 135/203).
J took 219–247/280–293, medians 237/287, down from 520–522/554–562.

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
| Parquet LIKE | 8 | 246.9/321.4/287.2 | 2042/2310/2178 | 3143/3056/3066 | 101239286/101236905/101237815 | 134.4/90.5 | 22153/17706 | 1.7/14.5/14.2 |
| Parquet LIKE | 32 | 198.9/336.4/260.6 | 2950/2953/2975 | 3355/3114/3124 | 101256186/101242279/101243243 | 184.4/124.3 | 21535/17315 | 13.0/50.1/46.5 |
| Parquet sum | 8 | 96.6/638.6/553.2 | 755/640/555 | 49/308/91 | 86693751/86698113/86698097 | 13.6/7.3 | 2942/1169 | 62.3/141.0/141.0 |
| Parquet sum | 32 | 105.0/614.6/565.9 | 1042/617/569 | 49/310/91 | 86693751/86698113/86698097 | 13.6/7.5 | 3001/1217 | 118.7/40.4/41.6 |
| Vortex LIKE | 8 | 48.0/83.5/282.1 | 346/376/322 | 333.5/346/346 | 45047326/45047276/45047276 | 13.5/2.0 | 3573/291 | 3.5/48.3/136.2 |
| Vortex LIKE | 32 | 40.5/52.5/208.8 | 468/469/387 | 326/328/346 | 45047356/45047348/45047276 | 10.8/7.1 | 2230/1736 | 11.7/46.5/83.0 |
| Vortex sum | 8 | 24.1/479.5/498.7 | 191/514/530 | 266/267/271 | 62166856/62174044/62178268 | 35.2/39.4 | 5258/4960 | 17.9/217.8/217.8 |
| Vortex sum | 32 | 26.7/474.5/525.8 | 259/507/559 | 266/269/272 | 62166856/62174044/62178444 | 36.1/38.5 | 5294/5015 | 46.7/217.8/217.8 |
| Parquet hits 1% | 8 | 182.0/284.9/271.7 | 1744/2168/2078 | 1800/1800/1800 | 879092239/879092239/879092239 | 78.3/62.8 | 16838/13763 | 43.7/646.3/645.3 |
| Parquet hits 1% | 32 | 199.0/291.7/288.0 | 2281/2361/2274 | 1800/1800/1800 | 879092239/879092239/879092239 | 91.3/65.5 | 19114/15223 | 109.3/564.5/528.5 |
| Parquet hits full | 8 | 626.1/655.1/657.0 | 5136/4100/4200 | 118/37/36 | 709408349/709408349/709408349 | 20.6/14.2 | 1091/462 | 789.4/1183.6/1178.6 |
| Parquet hits full | 32 | 604.4/642.2/698.1 | 6993/4585/4549 | 118/37/37 | 709408349/709408349/709408349 | 22.8/13.9 | 2528/528 | 931.0/1274.3/1227.4 |
| Vortex hits 1% | 8 | 195.5/312.0/214.3 | 863/1116/803 | 482/973/1227 | 851717088/854716172/851714108 | 35.2/19.3 | 8220/6120 | 125.8/1082.4/526.8 |
| Vortex hits 1% | 32 | 248.7/301.2/228.4 | 1172/1096/900 | 481/1012/1227 | 851714744/851700872/851714104 | 36.8/29.5 | 8425/7952 | 382.1/998.9/511.7 |
| Vortex hits full | 8 | 217.4/262.6/248.2 | 1001/1099/1048 | 1316/1826/2291 | 558027034/554630764/554573648 | 100.2/74.1 | 8821/9239 | 301.7/1049.4/1073.7 |
| Vortex hits full | 32 | 229.0/329.4/391.4 | 1151/1356/1583 | 1298.5/1987/2429 | 558181868/554738780/554573488 | 170.3/198.5 | 14146/20498 | 557.9/1032.9/1073.7 |

## Regressions vs the better of 9f51acf9 (A) and 83d70334 (L)

Percentages compare within sessions. Single-change controls used disposable
builds on 0058db3f. No tuning. The scan gate still serializes dispatch.

* Vortex LIKE wall +228/+308% and peak +190/+110% vs L. c71149be starts
  whole. Fewer boundaries saved CPU but starved workers. Restoring the old
  boundary changed 299/145 to 85/50 ms and at 8 gave 194 batches from 14.
* Vortex sum vs A, wall +11/+16%, CPU +10/+15%, gate hold +9/+9%.
  f92b2e3a alone took A from 476/496 to 543/522 ms at the same 733 batches.
  Gate time rose later, from 28/29 to 37/36 ms between 77f2fd1e and 3abbfc93.
* Vortex full at 32 vs L, wall +32%, CPU +16%, hold +47%, entries +38%.
  cbc65dcb minimized crossings per cut but made more cuts. Restoring just
  the old choice gave 69 batches from 120, 342 ms from 405 and 996 MB from 1074.
* Vortex hits reads rose 26/23% at 1% and 22/21% full vs L. f47cdea0
  excludes queue time from link samples. Undoing just this commit took
  1228 to 744 (1%, 8) and 2419 to 2065 (full, 32) with similar bytes.
* At 32, Vortex 1% entries rose 11% vs L (6794 to 7769 with f47cdea0),
  peak 8% vs A after 0058db3f. Full peak rose 5% at 32 and 16% at 8.
  Full at 8 also had 12% more entries, both within 3% on a five-pair repeat.
* Parquet time stayed within 5% or improved. Hold rose 9–10% on LIKE at
  32 and both hits at 8, below 7% on repeat. LIKE and 1% peaks rose 9/7%
  there. Peaks varied across repeats without a consistent offending commit.

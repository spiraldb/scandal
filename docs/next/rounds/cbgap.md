# ClickBench at eight workers

On 37b0dffa Vortex C2 parked an emit for 1M selected rows in a 2⁴⁰-address
file. Width 4 seeded a 4 TiB forecast. No unopened file drew that sum.
At 1,905 gate observations Live::full(0) denied peers with one owner,
no flights and ≤163 MB drawn. Each turn reserved up to 128 MiB.
Parking or settling refunds unused credit. Last drop refunds values. Neither resets
the forecast. At 1/8 per sample it took 63 closes to fall below 1 GiB.
The emit selection now gives 4 MB. Cursor ec81c75e uses page rows
(lattice/device/mod.rs:383).
Resolve unopened files before columns_of (device/mod.rs:187–194,
cursor/pages.rs:18–21). Prototype references are source checks only.

The dictproof timings say Parquet but bench/dictproof/cmpq.sh:5 and
the saved v9 byte counts match Vortex. Remeasured both. DataFusion
Parquet C20/21/22/27 first vs core reads 1161/1129, 2061/1932, 3144/3067,
2061/1497. Vortex reads 2332/1649, 1702/2057, 2429/2799, 1631/1991.
All answers matched. The idle loss reproduces on Vortex.

Dictionary::finish billed encoded entries plus an uncompressed string
cache and 16 bytes per view. Only the first resolver can fill that cache.
Keyed proofs (lattice/learn.rs:266, condition/domain.rs:101) use separate
entry results. The reserve moved to the first resolver. Over Vortex C20 the
sum of cell charges above 100 KB fell from 3,493 to 1,531 MB. They live
through the last scope or bound input. Cursor lattice/cursor/pages.rs:94
discards the weight. Cursor device/mod.rs:379–384 may double count
dictionary spans by summing them per starting page. Grants follow
the handoff and crossing pages (407–410, 557).

## Three alternating pairs per query, quiet.sh

Eight workers, Ohm 1.100.0-18 defaults off, no LTO, 16 CGUs. Medians
within each session. C2 isolates the selection fix. The other session
includes both fixes. All answers matched. RSS rose on C21 (779 → 941 MB).
C27 varied (587–920 ms after) and lost on median.

| Host / format | Query | ms | CPU ms | Reads | MB |
|---|---|---:|---:|---:|---:|
| DF Vortex | C2 | 346→108 | 540→622 | 442→478 | 68→68 |
| Duck Vortex | C2 | 220→83 | 563→593 | 380→397 | 68→68 |
| DF Parquet | C2 | 211→226 | 1369→1392 | 1838→1833 | 93→93 |
| Duck Parquet | C2 | 193≈189 | 1429→1427 | 1744→1746 | 93→93 |
| DF Vortex | C20 | 474→416 | 3020→2964 | 1611→1616 | 1820→1817 |
| | C21 | 562→532 | 3682→3871 | 2091→2018 | 2071→2072 |
| | C22 | 827→722 | 4495→4558 | 2789→2785 | 2286→2285 |
| | C27 | 663→720 | 4441→4517 | 1962→2015 | 1830→1830 |

DF Parquet C2 had no cold seed in the trace. Peak observed draw was 40 MB.
Idle to next dispatch summed to 4 worker-ms in one post-fix trace.
The four larger Parquet scans used 7.7–8.3 CPU seconds per elapsed
second on both engines. No corresponding credit collapse.

DF Vortex after both fixes, one trace each. Idle returns with credit,
reads in flight and no ready job were 474/491 (C20), 428/487 (C21),
562/965 (C22) and 443/518 (C27). DF helpers can take cached reads up to 64 KiB (files.rs:63).
Larger reads wait for the blocking pool, also used by the cursor
(device.rs:36, host.rs:125). C22 had 361 returns at zero spare, 139 with
ready work and no flight. One snapshot had 31 ready regions.
The stock forecast gates fresh work, but a file can park repeatedly
and accumulate inputs before close. At zero spare, full(0) serializes
even ready work. Distinguishing a resume that frees memory from one
that grows it needs more than the current single weight. Cursor
device/mod.rs:165–175 gates exposure, leaving ready work runnable.
In a separate three-pair diagnostic raising only the budget to 4 GiB
gave 420→397, 552→512, 690→610, 720→640 ms respectively. Kept 1 GiB.

DF C22 pread trace, timed pass only. First/core 2,541/2,702 requests,
2,321/2,282 MB, zero overlaps, 690/921 gaps of 1–63 bytes. The issuer
sees some four-byte boundaries together but separates required work,
evidence and offers and caps padding across small runs (engine/issue.rs
195–232). Cursor device/io.rs:33–47 sorts all offers together but its
slot share can still split neighbours. Dropped two trials. Relaxing the
small-run guard raised C27 reads 2,081→2,571. Removing the blocking
reader limit for large packets raised C22/C27 CPU by 11% in one pass.

Passed core (169), scandal-next (698), Vortex, Parquet, owner DataFusion
(35) and DuckDB (141), 2,000 generated
cases (6,250 executions), serial1/2 at 1 and 8 on both formats (60 DF
comparisons) and all 12 targeted answers against the first engine.
Step 1 only. No full benchmark suite.

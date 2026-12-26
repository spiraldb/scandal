# Cuts after slice3

All three review regressions reproduced on bb7416d7 with the described Late and halves helpers.
1. Unopened guards and grouping keys blocked peer ends. Let them cross while keeping undecided output segments intact.
2. Fixed projection opens formed a barrier. Reprice on the first open. A single poller now decodes while the second read waits.
3. Learned rates include unpacking. Charging per tested row restores the 3 µs filter to first place at 10/1024 rows.
4. A layout Dict shares an entries key. Embedded Dict slices also share the encoded array
(address checked), but each canonical gather can expand its Zstd table again. One/eight pieces
of field 4's 524288 values took 7.83/52.33 ms, against 1.33/1.37 with primitive values
(five alternating quiet runs). Only code ends are row ends. A table requiring frame work
now selects Whole. The default and inline tests verify one shared primitive result.
5. Keep opened frame indexes, exclude shared pages from private Concat runs on both paths,
and size a flight before discounting covered latency. A measured long link now asks once
for 1.6 MB instead of four 400 KB reads. Simulated Parquet CPU in slice.md rose from 528 to 745 ms
(RHP full 8), 2193 to 3871 (RP full 32) and 596 to 1062 (RP seven 32). I did not retime those.

A full queue could drain while one guard owned the tail. Leave a suffix at a shared end so the next free worker can divide it.

## bb7416d7 → 54b03ea8, 8/32 workers

Ohm 1.100.0-18 release, defaults and LTO off, 16 units. Temporary lattice driver with
join-counts, two readers, 128 slots, 1 GiB, open footers. Five alternating quiet.sh rounds.
H uses hits_0.vortex. Seven projects fields 4–10. SearchPhrase LIKE '%a%' and Params
LIKE '%scandal_no_matches%' return WatchID unless marked. The 1% and half filters return RegionID.
V is SF10 shipmode LIKE '%AIR%' returning linenumber or SF1 scalar sums on fields 0–6.

|Median|Wall ms|Process CPU ms|Batches|Reads|MB after|
|---|---|---|---|---|---|
|H sum(ClientIP) by EventDate|2.49/2.26 → 2.19/1.98|3.34/4.08 → 3.75/4.56|1/1 → 2/2|5/5|0.555|
|H LIKE|8.04/8.16 → 7.49/6.82|14.76/15.61 → 16.78/16.34|2/2 → 7/7|12/12|8.396|
|H Params no match|13.50/13.21 → 3.97/3.28|13.71/14.13 → 19.31/15.49|0/0|1/1|0.00008|
|H Params → ClientIP|14.09/14.35 → 4.55/4.81|14.71/16.01 → 14.84/15.24|0/0|3/3 → 2/2|0.125/0.126|
|H Params → RegionID|7.16/7.56 → 8.42/9.42|7.56/8.71 → 8.72/10.75|0/0|4/4 → 3/3|0.118|
|H 1%|4.35/4.27 → 4.39/4.24|8.05/8.57 → 7.69/7.99|2/2|12/12|8.019|
|H half|3.90/4.03 → 3.75/3.79|7.27/8.14 → 7.05/8.11|2/2|12/12|8.019|
|H full|52.99/49.74 → 49.08/48.77|193/277 → 186/272|8/30|391/393 → 389/396|90.775/90.790|
|H seven|2.49/2.94 → 2.21/2.66|11.40/12.64 → 10.24/12.39|8/8|23/24|4.001|
|V LIKE|285.25/41.23 → 48.26/44.18|333/426 → 333/453|10/115 → 138/177|202/314 → 318/326|45.047|
|V sums|427/425 → 445/454|458/459 → 477/487|733/733|268/268|62.174/62.168|

Slice3 starved LIKE at 8. At 32 its median rose 7% but the worst fell from 135.66 to 47.57 ms. CPU also rose on grouping and H LIKE.
The review omitted the Params projection. ClientIP reproduced 252 KB. RegionID slowed despite reading less than its prior 261 KB. Both were unchanged at one worker.
Sums still use about one core and slowed 7% at 32. No host changes.

All measured outputs at 8 and 32 matched one worker, including merged groups and 733 partial sum rows.
Release passed counted core 150, generated_cases 2,000 seeds (6,250 variants, zero skipped),
Vortex differential 16, seam, cuts default and inline, Parquet differential 20, planner 589,
lattice_review 6, ownreview 2 and mixed 2,000 seeds per mode. Skipped the existing ignored timing, empty projection and exact_reads tests.
DataFusion SF1 Parquet serial1 and serial2 matched all 30 new/owner comparisons. Q6 at 1 partition took 219/317 ms, at 8 took 53/356 ms.

# Joined 13

DataFusion V-C20 at eight, two runs per omission on 89f4b2943.
Reads averaged 2634 unchanged, 2435 without the footer lead, 2530
without ordering, 1502 without the dictionary trial and 1486 without
all three. Both ordering paths already require a heap. File zero had
one read at 1341472 for 831524 bytes, split into 617900 bytes of entries
at 1555096 then 213620 of codes at 1341472. Four bytes lay between them.

A covered wait was counted as a free request. Even a small rejection
rate could split every page. Keep the inputs together when the pull
can join them. The new two-chunk test saw offsets 0, 1, 10 without
the guard and 0, 10 with it. Separate codes can still be skipped.

## CPU and waits

Five alternating pairs bed6b2a8b → 89f4b2943, CPU ms. DataFusion
P-T1 648 → 637, V-C20 3045 → 2917, DuckDB P-C24 642 → 660. No
repeatable 5% cost. In that order Callgrind put inclusive buffer
retention at 0.42 → 0.23%, 0.51 → 0.39%, 0.04 → 0.02% of instructions
across the bank change. Profiles used rustix/use-libc on DataFusion
because Valgrind lost the vDSO. Only the paired runs measure CPU.

Ordinary charges and refunds use atomics. A refusal announces itself
then rechecks the balance against concurrent returns. Only debt or
waiters need the lock. The physical backing owns its charge. Page
makers divide their estimate among new allocations and pass credit
through selection. Vortex hides the backing owner, so makers still
compare slice ranges with their direct inputs. No bank address index.

V-C23, eight DataFusion partitions. First candidates around 10 ms
in both. In a 200 vs 147 ms trace the narrow scan took 71 vs 63 ms.
One partition then fetched 103 columns for ten winners in 98 vs 58 ms
(4240 vs 70 events, 54 vs 32 ms stepping, under 1 ms asleep on
the cursor). The cursor took fewer serial trips, 334 vs 435.
DataFusion now collects the positioned payload scan over the source
partitions. TopKSource::fetch_rows takes Arc<TaskContext> for that
collection. Root positions restore winner order.

V-T18 replay has no ordering work. Group pieces depend on ready work
and measured handoff time. Larger partials can first touch fresh
allocator pages after warmup. In one process 95 batches, max 16601
rows, 34 MB live became 40, max 131237, 86 MB, 14846 minor faults.
Back to 95 batches took 1640 faults. Holding the piece count fixed
across warm and timed runs gave 3928 faults for one piece and 3254
for eight. The slow mode occurred on both sides of joined11.

## Eight workers

Ohm release, LTO off, 16 codegen units, four rotations under quiet.sh.
All hashes matched. Median wall ms / CPU ms / reads / decimal MB.

| Host and query | 325ecfb03 | 89f4b2943 | 2823dd566 | First at 89f4b2943 |
|---|---:|---:|---:|---:|
| DF V-C20 | 340/2558/1498/1829 | 402/3097/2613/1812 | 340/2575/1520/1829 | 367/2330/2315/1828 |
| DF V-C22 | 433/3431/2498/2309 | 478/3692/2522/2310 | 431/3454/2498/2309 | 498/4322/2412/2291 |
| DF V-C23 | 194/667/970/353 | 220/720/1024/324 | 157/746/903/331 | 153/685/1374/354 |
| DF V-C24 | 95/443/293/75 | 101/477/304/77 | 99/466/301/77 | 110/573/320/85 |
| DF P-C24 | 135/793/438/131 | 134/775/417/120 | 132/761/414/119 | 136/747/437/128 |
| DF P-T1 | 102/624/156/52 | 104/653/165/52 | 99/632/178/52 | 98/602/198/52 |
| DF V-T6 | 36/116/90/35 | 34/106/89/35 | 31/103/91/35 | 33/110/152/35 |
| DF P-C23 | 637/1732/597/399 | 635/1611/563/350 | 271/1698/564/350 | 646/1762/549/395 |
| DF V-T18 | 136/733/142/45 | 136/729/137/45 | 130/720/137/45 | 138/746/190/45 |
| Duck V-C20 | 299/2288/1512/1829 | 332/2561/2247/1815 | 309/2361/1508/1829 | 312/2313/2248/1828 |
| Duck V-C22 | 372/2801/2417/2275 | 382/2835/2462/2275 | 379/2858/2429/2279 | 425/3130/2359/2296 |
| Duck V-C23 | 108/598/931/328 | 127/697/999/328 | 112/609/925/328 | 103/632/1324/383 |
| Duck V-C24 | 50/312/244/77 | 59/363/250/76 | 55/337/244/77 | 56/360/276/85 |
| Duck P-C24 | 100/726/391/126 | 94/666/370/118 | 86/611/373/119 | 89/618/394/128 |
| Duck P-T1 | 84/567/133/52 | 91/614/133/52 | 85/577/119/52 | 75/502/155/52 |
| Duck V-T6 | 23/93/49/35 | 24/98/53/35 | 24/97/49/35 | 22/105/111/35 |
| Duck P-C23 | 256/1740/501/357 | 233/1519/471/313 | 235/1545/471/313 | 256/1713/510/407 |
| Duck V-T18 | 95/546/118/45 | 86/497/117/45 | 87/512/117/45 | 87/492/136/45 |

P-top, one worker, 1 / 30 ms delay. Three single-round rotations gave
352 / 1579 ms at 325ecfb03¹, 194 / 492 at 89f4b2943 and 239 / 527
here. With five alternating pairs of three-round medians, 89f4b2943
193 / 480, here 190 / 479 (128 reads, 50.8 MB both delays here).
No dictionary trials. At 1 ms the second visit order covered 7–14
ready files, changing what could tighten the bound. At 30 ms all
19 remaining files were ready. V-T18 replay at eight, zero delay,
16.4 / 13.2 / 14.0 ms, 6203 / 3854 / 3096 faults in the three builds.

¹ Old replay includes the publication fix 257c8198f. SQL uses 325ecfb03.

## Checks

Ohm passed library and cursor integrations (427), forced cursor (55),
core/list (24), formats and tables (189), DataFusion (46), serial
DuckDB workspace (383) and Loom (38, all three log checks). Counts
overlap and exclude ignored tests. Four cursor generators and
generated_execution passed 2,000 cases each.

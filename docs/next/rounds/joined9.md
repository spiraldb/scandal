# Joined cursor 9

Merged 8befad76b without the owner, bank or outbox. Both engines issue reads on demand. A plan can still name objects that shadow the host's numbers. The cursor keeps the per-seat bells and decodes consecutive leaves of a page together.

Seed 779 failed on the merge before producing rows. DuckDB reported ZSTD for all four VARCHAR segments. Both ZSTD and plain strings list extra blocks. Only plain strings have the offsets that the overflow parser expected. The audit and eight queries now report unsupported ZSTD. The named regression covers the audit and scan.

Loom caught a missed wake when registration moved after the last look. The original order passed.

On Linux a DataFusion partition can spend a step on RWF_NOWAIT. The blocking pool finishes a miss or a short read. The partial-read test preserves the prefix and counts one read.

Arrow now keeps zone evidence when only validity is needed. Parquet point reads check selected pages at zero latency and charge every extra byte at normal latency to bridging. The joining policy is unchanged.

## DuckDB local reads

Kept local reads on workers. At 29e4b7337 async tasks took demand beyond active workers. Eight workers, three alternating cold and warm pairs per arm, ms. The trial timed out after 4 s in 14 of 24 runs. Completed answers agreed.

| Query | Workers cold / warm | With async cold / warm |
|---|---:|---:|
| V-C20 | 761 / 282 | 748 / 521 (one warm completion) |
| V-T6 | 27 / 20 | timeout / timeout |
| P-C24 | 123 / 98 | timeout / timeout |
| P-T1 | 99 / 90 | 111 / 106 |

cache-drop.sh deletes Ohm builds. Used POSIX_FADV_DONTNEED on inputs, checked zero resident pages with mincore, then warmed by running the query, using workers after a timeout.

## Short list

Ohm release builds at eight workers, medians of three rotations in quiet.sh. Answers matched across all arms in all 36 comparisons. Rows show every slowdown over 5% against 5ab8a297f or the better alternative (F first engine, N native reader). Each measurement is wall ms / CPU ms / reads / bytes. Percentages compare joined9 with the column named.

| Host | Query | vs base | vs best | 5ab8a297f | Joined9 | Best alternative |
|---|---|---:|---:|---:|---:|---:|
| DataFusion | P-T1 | +17.8% | +28.3% | 93.73 / 598.5 / 127 / 52332105 | 110.41 / 712.2 / 203 / 52335756 | F 86.03 / 565.0 / 198 / 52337868 |
| DataFusion | P-T6 | +23.3% | +11.4% | 50.84 / 289.6 / 223 / 48247981 | 62.68 / 348.3 / 254 / 48158312 | F 56.24 / 346.9 / 347 / 48168115 |
| DataFusion | P-T9 | +8.7% | -6.0% | 183.79 / 1185.4 / 202 / 100858644 | 199.74 / 1344.0 / 359 / 100859661 | F 212.43 / 1435.1 / 143 / 101965708 |
| DataFusion | P-T18 | +8.5% | +1.8% | 146.82 / 853.1 / 248 / 48875912 | 159.30 / 923.0 / 324 / 45731620 | F 156.48 / 923.6 / 256 / 50213276 |
| DataFusion | P-C2 | +8.6% | +5.3% | 174.59 / 1164.7 / 1825 / 92358140 | 189.56 / 1327.4 / 1825 / 92358140 | F 179.96 / 1319.0 / 1826 / 92381232 |
| DataFusion | P-C20 | +4.2% | +9.2% | 1296.33 / 10200.2 / 1140 / 2088485092 | 1350.81 / 11188.4 / 1141 / 2073527812 | F 1236.76 / 10060.6 / 1141 / 2073527812 |
| DataFusion | P-C23 | +3.5% | +7.7% | 624.10 / 1904.3 / 582 / 451054352 | 646.14 / 2016.4 / 633 / 436267820 | F 599.77 / 1729.1 / 552 / 400163160 |
| DataFusion | P-C24 | +10.0% | +23.6% | 139.80 / 776.9 / 425 / 119160441 | 153.77 / 912.3 / 429 / 123516140 | F 124.39 / 726.3 / 437 / 126281038 |
| DataFusion | V-T6 | -12.5% | +5.6% | 34.98 / 95.8 / 86 / 34605781 | 30.59 / 133.5 / 146 / 34602557 | F 28.96 / 135.7 / 136 / 34602597 |
| DataFusion | V-T9 | +3.7% | +5.2% | 147.23 / 809.6 / 229 / 71365893 | 152.66 / 957.8 / 327 / 71353705 | F 145.18 / 875.0 / 312 / 71384401 |
| DataFusion | V-C2 | +18.7% | -8.6% | 88.28 / 512.3 / 442 / 67504701 | 104.75 / 640.5 / 441 / 67504705 | F 114.55 / 703.1 / 593 / 67504105 |
| DataFusion | V-C13 | +10.0% | +4.7% | 1307.11 / 9244.0 / 873 / 537182689 | 1437.88 / 10067.1 / 1011 / 536823605 | N 1373.99 / 10315.7 / 835 / 540983581 |
| DataFusion | V-C20 | +6.8% | +11.2% | 313.59 / 2681.6 / 1626 / 1830773205 | 334.88 / 3091.6 / 2350 / 1829221725 | F 301.20 / 2518.3 / 2329 / 1826805537 |
| DataFusion | V-C23 | +49.5% | +93.4% | 184.34 / 707.9 / 1017 / 438044161 | 275.68 / 1423.2 / 1491 / 867517977 | F 142.56 / 601.8 / 1372 / 339155525 |
| DataFusion | V-C24 | +42.6% | +42.8% | 100.91 / 494.3 / 323 / 81266353 | 143.87 / 910.3 / 393 / 150187085 | F 100.77 / 576.3 / 374 / 105514469 |
| DuckDB | P-T18 | -8.7% | +5.5% | 127.22 / 800.5 / 236 / 48451749 | 116.18 / 682.4 / 280 / 44700773 | F 110.14 / 654.1 / 212 / 50032335 |
| DuckDB | P-C20 | +2.8% | +10.4% | 1168.56 / 10013.0 / 1098 / 2073445515 | 1201.35 / 9473.0 / 1098 / 2073445515 | N 1088.05 / 9792.7 / 1002 / 2085160570 |
| DuckDB | V-T18 | -9.7% | +5.6% | 95.97 / 565.4 / 125 / 44601508 | 86.71 / 505.3 / 123 / 44597616 | F 82.12 / 463.8 / 151 / 44597612 |
| DuckDB | V-C23 | +10.1% | +52.0% | 138.23 / 833.0 / 854 / 366978132 | 152.23 / 957.4 / 1179 / 685573164 | F 100.18 / 607.4 / 1353 / 394247016 |

A separate rotation included dd42786c2. For DataFusion, P-T1 was already slower at joined8. P-T6 and V-C23/24 slowed in both intervals. V-C23/24 already read 872/153 MB at joined8 against 428/82 MB at base. The other seven losses appeared between joined8 and joined9, including V-C20 at 287 to 326 ms and 1,432 to 2,270 reads.

DuckDB V-C23 did not repeat the loss in that rotation (148 / 143 / 122 ms for base / joined8 / joined9). No finer attribution.

Final verification covers the cursor suites with all four generators at 2,000, core, formats and tables forced to the cursor, Vortex join-counts, DataFusion, DuckDB workspace and Loom. Nine cursor gaps remain as in joined8. No full 2,000-file DuckDB sweep, opt-in fixtures, mixed 20k, formatting or clippy.

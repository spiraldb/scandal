# D43 (1) — cuts at the end of a scan

On 57784af5 the scaling regression failed with four 122,880-row outputs at 16 workers.
One worker got the expected four. Both opened each leaf once.

Parquet can still decompress one page concurrently. In hits_paged.parquet the compact
header at byte 32,726,553 is the only one with uncompressed length 1,528,533 and
compressed length 309,405. In bench/tail16/cut{8192,16384,32768}.ev, 16 scans each,
that pair occurs in 48, 26 and 16 zip events. All repeats overlap across workers.
Chunk::open_whole indexes pages lazily. Chunk::page_data decompresses before calling
get_or_init. The reader should do the fallible decompression inside once initialization
for crossing pages, sharing failure too. Keep the single-owner whole-page fast path.

## Rule

Keep the usual page cuts. With no earlier end, estimate how many ordinary pieces the
remaining candidates make at this interval's coarse size. The parent still knows
its total candidates even after handing siblings to peers. Cap the remaining span
by that count. Refining a file replaces its address-space allowance with actual rows.
This is an estimate. It can count siblings already claimed or miss candidates across gaps.
Add locally cut batches and estimate published work from required unopened bytes
divided by the first leaves' bytes, clamped to existing batch byte limits.
The global ready queue is private to scan.rs. Already opened work there is invisible.
If short of workers, use the 32 Ki row target. No extra cuts under a limit or at one worker.
No new reads to find boundaries. The existing slot stays with both halves.
Estimating future rows by filter selectivity instead caused 196 batches on q6 at 16
workers against 49. Rows that only decoding rejects still need that work.

## Paired measurements

All scans.py cases with 1/8/16 workers and 4/8/16 readers. Each cell lists **output batches,
largest output rows, CPU ms, reads, bytes, quiet ms**. Before/after, a single number if equal
at shown precision. Two blocks in opposite orders, 3 runs at one worker and 6 otherwise.
Medians excluding each warmup. CPU is mean child user + system per scan including warmup
and startup. Ohm defaults off, release LTO off, 16 codegen units, scans.py allocator settings.
Four quiet.sh runs in bench/cuts, two exploratory, then final.json below and repeat.json.

Case | 1 worker | 8 workers | 16 workers
---|---|---|---
one | 49 35093 183.2/173.1 108.5 41410551 160.4/151.3 | 49/50 35093 222.5/217.1 111.5/110 41410551 27.1/26.5 | 49/65.5 35093 296.6/305.8 118 41410551 22.0/22.2
q6 | 49 2437 235.5/226.0 218/222 48581835 204.9/199.9 | 49/55 2437 264.1/279.6 213.5/214 48581835 33.9/32.0 | 49/76.5 2437 364.2/393.5 255.5/253.5 48581835 27.0/28.6
q1 | 49 121315 347.9/346.0 107.5/107 52756993 324.3/318.1 | 49/53.5 121315 415.2/416.4 104.5 52756993 50.0/49.6 | 49/68 121315 572.1/579.6 117/118 52756993 39.6/38.8
li_full | 49 122880 208.2/207.0 148 43981998 177.3/182.4 | 49/52.5 122880 254.8/256.6 148 43981998 31.2/31.7 | 49/52 122880 345.7/346.9 148 43981998 24.6/24.8
li_point | 1 1 9.7/9.6 6 1066758 5.7/5.8 | 1 1 12.0/11.6 6 1066758 7.2/6.8 | 1 1 16.5/16.8 6 1066758 8.0/8.5
cb_range | 2 5735 10.0/10.4 10 677590 5.8/6.4 | 2 5735 11.9/11.8 9 698727 4.5/4.4 | 2 5735 16.8 7 719592 5.9/5.8
cb_user | 90 2 121.8/120.2 316.5/315 6777176 103.6/105.4 | 89 2 149.6/151.3 287/288 8054946/7929771 19.4/18.8 | 90 2 194.3/192.7 294.5/292.5 8039693.5/8049849.5 15.4/15.1
cb_like | 150 16667 619.2/609.8 21 17297468 603.0/589.8 | 140/147 24007 727.8/687.2 20 17297468 93.3/86.9 | 140/149 24007 842.9/856.6 21 17297468 56.5/56.4
cb_full | 150 66667 309.8/309.0 30 22345331 290.0/289.5 | 132.5/141 125002 371.1/378.5 28 22345331 47.1/45.6 | 131/144 125000/120124 463.4/476.4 27/28 22345331 33.7/32.9
hits_counter | 5 120690 88.8/89.0 21 19124315 71.0/69.8 | 5/14 120690/30241 101.5/142.0 20/22 19151846/19109849 24.5/24.1 | 5/14 120690/30241 114.8/189.9 20 19151846 27.1/26.1
hits_counter.p | 15 120690 128.3/126.2 73.5 22304067.5 108.2/105.6 | 17.5/18 120690 148.2/151.5 83/86.5 22308141/22304067.5 23.8/23.9 | 17/25 120690/60376 185.5/203.9 84.5/85.5 22299994 26.9/22.1
hits_user | 1 3 10.5/10.1 6 1859429 6.6/6.4 | 1 3 12.7/16.7 6 1859429 4.8/4.9 | 1 3 17.7/24.5 6 1859429 6.0/5.9
hits_user.p | 1 3 17.2/15.9 24 5670205 11.9/11.6 | 1 3 21.2/21.3 24 5670205 4.1/4.2 | 1 3 31.5/31.1 24 5670205 5.7
hits_like | 8 54 105.2/103.8 17 19990577 89.0/86.2 | 8/15.5 54/44 119.8/169.1 18 19976111 24.0/25.7 | 8/12 54 138.0/181.9 17.5/17 19983344/19990577 28.2/27.0
hits_like.p | 37 54 579.3/575.6 76 92734567 546.8/549.9 | 36/40 54 660.1/667.7 63.5 92773836/92820031.5 81.0/78.8 | 38.5/47.5 54 817.9/837.3 60.5/62.5 92749512/92770185 58.9/58.0
hits_phrase | 9 16286 16.9/16.8 19 2407308 11.1/11.9 | 9/24 16286/15824 22.0/27.4 19 2407308 4.5/4.7 | 9/18.5 16286/15824 29.9/39.2 19 2407308 6.2/6.0
hits_phrase.p | 33 73787 169.2/166.6 73 30840148 153.7/149.2 | 33/44 73787/66744 196.4/205.5 77.5/78 30840148 30.2/26.3 | 33/53.5 73787/66744 249.3/265.7 80 30840148 24.6/21.5
hits_adv | 9 3610 14.6/14.3 19 1140558 10.0/9.9 | 9/24 3610/3575 18.4/23.0 19 1140558 4.0/4.2 | 9/22 3610 24.0/32.2 19 1140558 5.0/5.3
hits_adv.p | 50 3610 33.1/32.7 101 1965808 26.1/25.8 | 57/61 3610 45.3/46.4 106/108.5 1969935/1961018.5 7.0/7.1 | 57/63 3610 65.3/65.2 113/120 1997867/1960719.5 7.9/7.2
hits_full | 9 122880 100.4/99.5 36 27634018 83.8/78.4 | 9/15 122880 116.9/151.5 36 27634018 22.6/23.2 | 9/16 122880 133.0/181.3 36 27634018 24.2/24.4
hits_full.p | 37 122880 508.8/499.9 102 122717703 467.5/464.5 | 37/40 122880 581.2/603.8 101 122717703 69.0/69.4 | 37/41 122880 739.1/752.5 101/100 122717703/122744892 50.3/50.9

Independent repeat of four cases, same columns, 4 alternating blocks of 9, first dropped.

Case | 8 workers | 16 workers
---|---|---
q6 | 49/57 2437 280.8/278.8 216/213 48581835 35.3/35.5 | 49/76 2437 368.5/382.6 254/255 48581835 27.8/28.4
cb_full | 132/141 125001/125002 383.9/367.1 27.5/28.5 22345331 47.6/46.3 | 131/144 120133/120124 489.5/475.3 27/28 22345331 34.3/33.3
hits_counter | 5/14 120690/30241 99.7/140.2 20/21 19151846/19124315 24.5/24.2 | 5/14 120690/30241 113.4/185.0 20 19151846 26.5/25.8
hits_counter.p | 17 120690 147.4/148.9 82/83 22308141 23.8/23.6 | 17/25 120690/60376 183.0/199.4 84/85 22299994 27.3/21.1

At 16 workers hits_counter.p halves the largest output and saves 6.2 ms in the repeat.
Some final intervals stay coarser than 32 Ki as smaller cuts consume the shortage.
cb_full at eight adds nine outputs with no repeatable time loss. q6 at 16 costs CPU.
Unpaged hits_counter at 16 spends 63% more CPU for little elapsed gain. Unpaged hits_like
and hits_full also spend more CPU. These measurements do not isolate decompression.

## Checks
109 active scandal-next tests passed (8 ignored including D23), plus 2,000 generated_cases.
Final simulated and threaded oracles passed 10,000 each after earlier timeouts and freezes.
Parquet, DuckDB, Vortex and Lance tests passed. All 21 row counts and hashes matched at 16 workers.

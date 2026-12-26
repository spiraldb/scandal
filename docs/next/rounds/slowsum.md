# VX lineitem, one worker, f88621a3
Predictions before measuring, present (P) vs Serial (S)
- Fresh buffers are my first suspect. S faults tens of thousands more pages. Keeping the heap (high mmap and trim thresholds) should close most of the gap.
- If regions overflow 1 MiB L2, S misses and stalls more per row even with a warm heap. Smaller regions should still win there.
- If cuts are wrong, expect larger groups or crossed chunk ends, repeated unpack or take_chunked in S. Matching P's cuts should remove that work.
- If use is too late, expect misses in the consumer. Less likely for sum since P collects projections before grouping and S groups inline.
- An extra canonical copy would show more bytes allocated or copied and samples in conversion or memcpy.
- Expensive final drop would concentrate excess CPU in free or unmap after producing the last batch.

The instruction model assumes reused memory. glibc returned the top of the heap between grouping batches. The next writes faulted it back in.
On five warm scans perf stat counted 20,920/142,838 minor faults P/S for sum and 1,553/66,018 for full, zero major. A temporary lattice probe excluded file load.
This VM rejected cycles, dTLB, L2, LLC and stall events. Callgrind simulated 1 MiB data misses of 3.72/6.95M sum and 1.23/1.98M full. At 32 MiB these were 0.30/0.26M and 1.15/1.15M.
perf record (cpu-clock) put 14/13% in the sum gather and 49/48% in full dictionary code checks. No extra canonical copy or cross-chunk take. P groups later than S.
Sum allocated 182/184 MB. strace showed S shrinking brk by 5 MiB repeatedly, 120 MB per scan, no warm munmap. Final drops took under 0.2 ms.
Full kept 63/62 MB through output. S trimmed 45–55 MB per warm scan versus P's 1 MB. Drop cost 2.1/4.5 ms, most cost came on reuse.
Isolated CPU ms P/S, default then D13 (both thresholds raised), sum 99/140 then 100/99, full 105/108 then 103/82. Raising only mmap or only trim left S sum at 132 or 164 ms.
Cutting S from 256K to P's usual 64K rows still faulted 26K pages. With D13 smaller batches gave no gain. Full keeps the same output lifetime and allocator sensitivity.
Integer Sum now uses the checked SumV2 slot loop with its own zero and overflow semantics. Removing permutation, copy and gather saved 120 MB but left 11K faults.
Cutting grouped regions at 128K rows also removes the rest (0/0/28 faults), but it is a remedy for one allocator and raised instructions on lineitem PQ by 11%.
It is not kept. The kernel's slots belong in scratch that a worker keeps between batches. The table below was measured with the cut in place.
Warm S sum now allocated 71 MB, faulted 0/0/28 pages and took 515M instructions vs 544M. Isolated default P/S 98.6/139.3 → 74.1/81.1 ms, D13 95.7/97.0 → 64.3/77.1.
Ohm 1.100.0-18 defaults off, release LTO off, 16 units. Counts first. All 24 matched P, reads and bytes unchanged. S regions rose 23→183 and recipes 155→955 here, 53→69 hits PQ and 1570→2158 lineitem PQ.
One quiet.sh sweep, median thread CPU ms of three warm alternating P/S pairs per version. S before→after, default glibc.
| File | Full | 1% | 50% | LIKE | Count | Group sum |
|---|---|---|---|---|---|---|
| hits PQ | 575→694 | 9.14→8.99 | 8.96→8.81 | 11.2→11.7 | .102→.095 | 7.06→5.94 |
| hits VX | 90.2→88.9 | 3.44→3.38 | 4.00→3.95 | 5.13→5.04 | .021→.021 | 15.1→14.6 |
| lineitem PQ | 1036→924 | 2.07→1.44 | 20.1→12.7 | 66.1→85.8 | .471→.727 | 164→201 |
| lineitem VX | 106→108 | .94→.96 | 1.16→1.15 | 25.7→28.9 | .020→.023 | 158→78.9 |
Non-group recipe and region counts were identical. P also shifted (hits PQ full 545→631, lineitem PQ LIKE 65→91). Isolated lineitem PQ sum, three alternating pairs, S 161.8→123.2 despite 797→889M instructions.
72 lattice and 34 group tests passed, one timing test ignored. SCANDAL_CASE_COUNT=2000 generated_cases passed 6,250 executions. No threaded run.

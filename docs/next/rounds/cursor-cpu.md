# Cursor CPU at eight workers

Starting point 97de0dc2. DataFusion compare, ClickBench SQL and tie
breaks from arms/run.py, one process per query. No wall comparisons.

First lead from the cursor-sql before-stock binary, to recheck on the
base build. P-C20 read identical bytes in 1,161 reads. Counting malloc,
calloc, realloc and aligned requests gave 444k calls for 6.05 GB on
first and 368k for 6.07 GB on cursor. A separate run saw 268k vs 663k
minor faults and 1.85 vs 2.85 kernel CPU seconds. About 519k cursor
faults were on Tokio workers and 141k on the 32 read threads. V-C20
had 20k vs 83k faults, 71k on cursor readers alone.

Perf recording was denied. Callgrind on hits_0 with --scan-only avoids
rustix's vDSO clock failure. P-C22 took 544M vs 509M instructions,
including 274M each in decode_parsed_page. V-C20 took 93M vs 84M,
including the same 7.2M in the AVX2 substring matcher. One file
cannot show how many buffers stay live across files.

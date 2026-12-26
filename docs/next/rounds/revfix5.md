# Review repairs against c0767b8c

4. Placed::contains includes the occurrence itself, even after taking its path.
Removed the narrower of two consecutive refinement filters. No observable change expected.
1. Four sharers then separate pages issued 1 → 8 before landing. Driving to idle with
2,048 sharers leaves one flight, eight excess waiters and the unvisited suffix.
6. Queue regressions failed before and passed after preserving the declined head and
containing settlement panics. Linux polls reuse 64 KiB per thread and copy only full hits.
A projection does need discovery subscriptions for More naming a cell. Corrected the comment.
3. DataFusion bank capacity follows process parallelism. Queued demand recruits up to
one transfer plus measured overlapping waits. Synthetic 16-packet test with 32 slots
recruits at most eight for cached reads and all sixteen at 30 ms, none before submit.
7. Two zones asked an index twice in the scalar path. Membership now belongs to
the table range and judge checks it before either path, including after dictionary meets.
5. DuckDB accepted a changed mtime after output started. Both engines now check
the bound handle’s dev, inode, length and mtime once before Done. DuckDB omits ctime.
Queue Loom passed (16 and 27 schedules). generated_cases passed 6,250 executions on 2,000 seeds.
Core and scandal-next passed (824, 13 ignored), DataFusion present 34 passed.
Extra Parquet membership differential passed on present. Owner fails its positive-key
leaves_opened assertion identically at base and here. Owner stats leave that counter zero.
DuckDB passed both engines (381 each, 3 ignored). DataFusion owner 33 plus one
timeout also seen on base. All 8 lifetime tests passed on retry with the final reader
limit. Reran queue tests and Loom after tuning, not the whole host suites.
Ohm 1.100.0-18 release, LTO off, 16 units, raised malloc thresholds, quiet.sh,
three alternating pairs. Median CPU ms base → fixed at 8 / 32, counts matched.
Lattice LIKE 1942→2004 / 2607→2723, hits 1% 1985→2057 / 2231→2248. Within 5%.
Neither cited report specifies a 30 ms case. Used the 30 ms simulator (1% tail,
8 workers), reads / decimal MB / CPU ms, matching 21,422,018 and 200,965 rows.
LIKE 64 slots 2026/45.30/1249→1997/45.30/1293, 256 slots 2396/45.41/1313→2019/45.33/1261.
Hits 400/175.50 unchanged, CPU 364→376 at 64, 361→383 at 256 (+6%).
DataFusion owner scan CPU including startup, LIKE 2792→2589 / 3502→3402 (51,428,430 rows),
hits 2208→2240 / 2598→2743 (+6% at 32, 1,005,457 rows). Serial suites matched at 1 and 8.
Cached reader starts (strace) fell from 8 to 2 LIKE and 4–5 hits at both widths.
A linear latency ratio started 16 on cached hits. Square root damps transient slow reads.
SF1 Q6, delay per blocking reader pread, reads and scan CPU ms, 48.16 / 48.17 MB.
+5 ms 354→339 and 429→420 / 443→436 and 711→653.
+30 ms 355→349 and 437→463 / 434→438 and 662→721 (+6% / +9% CPU).
With +30 ms Q6 started 8→16 blocking readers at both widths (strace).

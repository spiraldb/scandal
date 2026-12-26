# Reader depth

Start DataFusion at one. Double when queued bytes outlast a mean service
interval and delivery improves. Confirm marginal gains over two waves,
then try halves until the loss exceeds the observed spread. Link's short
window alone cannot compare two depths. One pool remembers across scans,
parks idle readers and retries at doubling intervals if stuck at one.
A twofold rate shift reopens the search. A change in parallelism alone
can go unseen above one. DuckDB seeds from its host slots for concurrent
opens. DataFusion allows 1 GiB of reader stacks, 2 MiB each.

Planning up to the stack ceiling gave V-sparse 310 reads.
It now plans one piece per worker plus a running wave and a refill.
Only running readers divide the bytes when grouping ranges. The bank
still owns reservations.

`scandal-next-io` release test `sweep::sweep -- --ignored --nocapture`,
262,144 reads, ±5% service jitter, one shared wire, ordered landings.
Try every useful fixed depth through 1,024, ties to fewer. Start at one,
a tenth and ten times best, clipped to the host. After 5%, 132/132 pass.
Worst time 1.0702× on cache → 30 ms at 4 KiB, peak active readers 2×
on one lane. Parked OS threads stay available. At 131,072 reads 9/132
miss. A cold change costs up to 14.1% extra time. With a high seed the
probe can still be draining at 5% (512 vs 64 on 4 KiB NVMe).

Eight workers, cursor, 635af27d / 3acef88bf. Medians of five alternating pairs.
Ohm 1.100.0-18, defaults off, 16 units, no LTO. Logs in
`/mnt/nvme/sn/bench/readers-found/{s19,short5,q6.out,r6.out}`.

| Case | CPU ms | Wall ms | Reads | MB |
|---|---:|---:|---:|---:|
| P-C20 | 10135 / 9859 | 1260 / 1209 | 1161 / 1141 | 2074 / 2074 |
| P-C27 | 10346 / 10526 | 1364 / 1332 | 1854 / 1649 | 2184 / 2310 |
| V-C20 | 2138 / 2315 | 290.4 / 272.9 | 2530 / 1549 | 1830 / 1831 |
| V-sparse | 94.5 / 98.4 | 16.9 / 11.9 | 124 / 85 | 98.2 / 96.0 |
| V-T6-30ms | 76.6 / 72.5 | 192.4 / 189.6 | 59 / 64 | 34.5 / 34.5 |

V-C20 misses on CPU (+8.3%). Faster delivery can cost more CPU.
Larger grouped reads added 125 MB on P-C27. Excluding in-flight bytes
from the grouping calculation missed on V-C20 wall (+7.3%) and V-sparse
CPU (+15%), so the counter stays. No per-query adjustment.

SQL answers matched byte for byte, duel checked all three arms. One
30 ms replay took 247.7 ms. Passed eight reader tests, two Loom models,
nine DuckDB device tests, 22 cursor tests and 2,000 seeds each for
both cursor generators and scandal generated_execution.

# Readers integration

DataFusion retains the asynchronous host load and shares its Files handle.
Only dense plans cache column statistics. Exact bounds need format certification.

The compare host takes owned reads from step. Local workers respect the
pread queue. The object store limits requests and drains before counting.
Tracing keeps per-worker CPU and waits separate from all-workers-idle events.

Nested Parquet tests now load typed plans through Scan::load, including
forced page refinements. Their observer records the data reads separately.
Iceberg binds field IDs while the Parquet footer is available. The chunk
decodes physical values, then promotes the selected run, including pages.
Only unchanged domains offer physical bounds. Delete files are typed cells
shared across files, with positions shifted into each group's coordinates.

Group 1 check with tests and heap feature passed, 160 tests passed.

Lance finding 6 reproduced before the fix (i64? refined to i64).
A shared physical footer now accepts the manifest type per column and
rejects unrelated types. Both nullability changes pass on unchanged files.
A required column over an all-null page fails as expected.

Group 2 checks passed. All 207 tests passed after restoring Iceberg's
reverse completion of a whole wave. A step can return only part of one.
21 rows took 4,158 bytes and one shared position read. Completing each step
immediately gave the same rows but read that 930-byte cell twice on base2.

Group 3 check and 147 tests passed. Aggregate answers stay independent
of certified pruning bounds. Scan construction binds the static filter
before publishing the handle. Ordered merge issues reads only after
admitting an input to a wave. DuckDB already used the owned worker API.

Physical Rust lines in src and tests from each reader branch to integration

| Reader | src | tests |
| --- | ---: | ---: |
| Parquet (pqnested) | 1,332 → 1,372 | 1,005 → 993 |
| Iceberg | 338 → 270 | 395 → 395 |
| Lance table | 188 → 188 | 246 → 277 |
| Lance file (lancetable) | 960 → 967 | 440 → 427 |

Production shrank by 21 lines overall. Parquet gained the table binding
and promotion code. The Lance file reader gained manifest type checks.

Group 4 check passed. DuckDB host and adapter passed 354 tests with
TMPDIR on NVMe after /tmp filled. All 210 enabled scandal-next* tests passed,
including 17 DataFusion tests and seven DuckDB reader tests rerun with
DUCKDB_BIN=/tmp/duckdb-cli/duckdb. Both oracles and generated_cases passed
2,000 seeds each. Ohm CI profile, six jobs. Ignored tests including D23 stayed ignored.

Merge with scandal-next
The old decimal test failed with E0599 on resident_zone_table. It now requires the resident proof table.
Bypassing the signed-byte guard for page proofs returned non-null minima for both old writers. Guard restored.
The promoted Iceberg test first rejected an i32 codec for an i64 leaf. The codec now declares the table type.
Delta decoding then returned i32 for i64. Whole chunks and pages now share the promotion step.
Without holding_bytes, Iceberg read twice and Lance six times. Both tests now count one data-file read.
Parquet holds the bytes after binding, Lance on the file or each manifest column plan. Neither keeps a tail store.
Only certified extrema answer exact queries. Measures disable gap reads and preserve optional read selection.
Four aggregate tests failed on nullable i64 codecs in non-nullable leaves. The fixture now sets nullability at construction.

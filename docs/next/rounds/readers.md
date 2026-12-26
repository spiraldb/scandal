# Reader depth

Base 635af27d. The virtual device has parallel service lanes and an
ordered, shared transfer link. The oracle tries every useful fixed depth
and breaks ties toward fewer readers. Time and peak concurrent reads
exclude the first 5% of completions. The event queue checks the oracle
on mixed sizes. 262,144 reads, host ceiling 1,024, ±5% service jitter.
All 132 trials passed, worst 1.0702× time, 1.9845× peak active readers.
At half the length 9 miss (1.141× time or 8× readers). A noisy early
comparison can hold one reader too long on V-sparse. Host checks in progress.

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

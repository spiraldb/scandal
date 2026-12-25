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

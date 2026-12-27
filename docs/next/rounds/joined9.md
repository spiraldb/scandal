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

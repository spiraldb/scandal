# DuckDB device handles

The new device is mounted under native_io::file_system so its tests run
with the adapter. The shipped SQL scan still uses its existing I/O path.

The new regression failed before the change. One stateful handle took
1.39 s to serve 64 reads with 20 ms delay and 16 slots. The device now
uses the same exclusive checkout pattern as native_io's idle list. A read
takes ownership of a mutable cursor. The first open determines whether
one handle can serve concurrent positional reads. Each further open
checks its strong tag before use. Only a reader thread can request a
cursor. Queued reads and refills count toward the name's lifetime, and
the last completion releases the idle list outside the queue lock.
Local handles stay shared until device drop. An empty revision pins the
first strong tag across idle periods. Without any strong tag the device
must keep the original handle exclusive to avoid mixing revisions.

[DuckDB v2.0.0 ParquetReader](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/parquet_reader.cpp#L1815-L1856)
has a scan-state handle backed by a shared scan handle in this version.
A raw stateful VFS handle still requires exclusive access here.

## Loopback httpfs

The prior adapter harness under target supplies a live DuckDB context
in a transaction. The original 256 KiB fixture yielded just one GET due
to read-ahead. I used 64 one-byte ranges spaced 16 MiB apart in a virtual
1 GiB object with a strong tag, delaying each GET 20 ms. The server used
a backlog of 128. A cold open cost one HEAD. Subsequent opens reused
DuckDB metadata after the first open completed. Each handle checks the
tag DuckDB returns, which may be cached. This does not force a fresh
origin validation. The device receives no object size in Name.
Disabling the external file cache still produced one HEAD and 64 GETs,
with only 64 bytes of payload.

With the default cache every run returned the expected bytes with one
HEAD, 64 GETs and 262,144 payload bytes. Three alternating pairs on a
busy machine, in ms, with Ohm release, LTO off and 16 codegen units.

| Run | Original | Pooled |
| --- | ---: | ---: |
| 1 | 1962 | 202 |
| 2 | 1932 | 231 |
| 3 | 1835 | 173 |

The generated_cases regression passed with SCANDAL_CASE_COUNT=2000.
No full SQL benchmark, live cloud run, Loom run or independent review.

All nine checked-in device tests passed with Ohm and the ci profile
using the adapter's library test filter device::tests. The simulation
completed four groups of 16 in 85 ms. It verified 16 opens and all
16 closes before dropping the device. The tests rejected a replacement
between simultaneous opens and a changed tag after an idle gap.
The release harness also counted one open for 64 ranges of a real
local file and checked the returned bytes. The loopback server and
context bridge were temporary harness files under target.

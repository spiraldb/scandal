# File ownership and Q1

|Review|Check and change|
|---|---|
|1|The second occurrence accepted a different version in the failing test. Equal names now share one pin and keep separate ordinals.|
|4|Several finishers could all see the same pending span. Discovery always deposited a handle. Removed Handoff and more_for_object. Each DuckDB task pulls again while work exists. A later task can pay another open.|
|5|A worker used to keep its reader between calls, including errors and parks. Each invocation owns it now. Unix validation checks the local path without opening a second handle.|
|6|An abort could bypass the last drop and a completion could refill the slot. Only active consumers may receive loans. The last consumer releases them before returning or waiting. Abort and completion close lending for all peers.|
|7|An interrupt never signalled the progress latch. The synchronous wait now uses the bind wait and checks interruption outside the lock. Its test sends no wake.|
|API|FileOps ties the operations to the handle. Removed handle accessors, closure plumbing and redundant wrappers. Inline prefixes are keyed by span. DataFusion owns its object store future.|

2–3 remain open for remote replacement and stale metadata. Carry optional ETag and version per object as in object_store, with If-Match on reads and no extra request. DataFusion already conditions GETs when available.

The DuckDB gate held one HTTP read while the pipeline parked. Only that
handle stayed open. Serial tests covered interruption, error, early stop,
3,000 files and revision changes. DataFusion exercised late completion,
park, completion, export failure, cancellation, unwind and early stop, plus
two scans with one blocking thread. The object-store concurrency test
expected exactly one first read. It got three even on 4393861a9. It now
checks concurrent reads with metadata concurrency one, independently of
initial demand. The worker generator passed at 2,000 cases. No full
suites or clippy.

## Q1

SF1 Vortex on 4393861a9. Four warm alternating rounds on node 1 via
quiet.sh, Ohm release as in harden13, load 30 at end. All 64 digests
matched within each host. Median query CPU ms at 1, 4, 8 and 16 workers.
Faults and system CPU include process startup.

|Reader|CPU ms|Rise|Minor faults, thousands|System CPU ms|
|---|---|---|---|---|
|DataFusion Vortex|871 1128 1290 1575|81%|66 101 114 150|179 308 338 490|
|DataFusion Scandal|405 519 572 629|56%|55 50 59 63|142 157 217 237|
|DuckDB read_vortex|385 510 568 625|62%|18 25 33 40|105 126 159 179|
|DuckDB Scandal|370 453 566 662|79%|44 52 68 78|154 176 247 311|

Both native scans pay substantial scaling costs. The shares differ,
especially system CPU on DuckDB. The machine alone is unproven.

Separate allocation stacks on the Scandal runs, glibc requests of at
least 64 KiB, counting realloc at requested size. MB requested, not RSS.
At one worker both hosts requested 142 MB in Vortex decimal canonical
width conversion and 142 MB in DecimalBuilder through fused Column::load.
At 16 those were 142 and 107–108 MB. Bitpacked filtering was 68–71 MB.
These return owned Vortex arrays. Reusing those buffers needs changes
to decoding or its allocator. Grouping scratch rose from 6 + 3 MB
(string_slots codes and Groups::indexed rows) to 33 + 16 in DataFusion
and 38 + 19 in DuckDB. GroupScratch already belongs to the worker and
reuses both vectors. No small per-page reuse fix identified.

# Cursor work and admission

Baseline 1cd8d23c, embedded control 0186e649. Ohm release, LTO off,
16 codegen units. Diagnostic builds log each selected decode and test,
count requested Rust allocation bytes and high water above the live
heap at scan entry, and difference /proc/self/stat minflt around each
scan. Includes thread startup and diagnostic output. No timing from
these builds. The counter implements alloc/dealloc over System so
reallocations are charged as fresh allocations.

First V-T6 scan per worker count, one native schedule. Rows in thousands.
Each condition ran 46 times. In all three scans price decoded 114,160
rows in 46 pages, discount, date and quantity each 6,001,215 in 46,
23 and 12 pages. These are codec mask counts. Vortex can defer execution.

|workers|minor faults control/cursor|allocated MB control/cursor|peak live MB control/cursor|quantity in/pass|date in/pass|discount in/pass|spares|
|---:|---:|---:|---:|---:|---:|---:|---:|
|1|3483/2803|41.0/45.2|11.8/13.1|5274/2425|3074/466|592/162|0|
|8|3824/2166|38.0/44.4|7.4/13.8|4737/2178|2679/406|1552/424|2|
|32|4392/4024|36.9/38.7|9.6/14.9|4682/2152|3973/602|796/217|30|

Faults do not explain the one-worker loss. The old eight-worker
Callgrind trace has a single seat producing a partial. Relative to
one worker the indexed tuple kernel adds 41.7M instructions and an
AVX2 filter kernel adds 35.0M before offsets elsewhere. FIFO placement
changes how many choices are made before the first measured test comes
back. A cold tie picked the last test. A seat selecting work need
never have measured the test another seat finished.

Changing only the cold tie to preserve column traversal order reduced
one-seat allocated bytes to 34,678,650, faults to 2,694, with exactly
the same peak and decode counts. Discount tested 6,001,215, quantity
1,516,537, date 829,487. The control tested discount 6,001,215, date
1,637,557 and quantity 248,078. Discount passes 27%, date 15%, quantity
46%. The cost of gathering a date after quantity and of evaluating
quantity before either mask is avoidable. Neither buffer reuse nor
moving work between cores changed in this experiment.

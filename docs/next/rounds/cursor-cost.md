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

## Checking the review

The next diagnostic used Linux getrusage(RUSAGE_SELF).ru_minflt and
summed Array::nbytes at the outer decoder return. This measures the
representation handed to the next operation, including shared backing
and deferred filters. It is neither heap growth nor the bytes touched
inside a subsequent kernel. The earlier allocation counter and the
test logger stayed in place.

In the 1cd8d23c build, the four returned column sizes were 18,004,992,
3,000,832, 9,002,496 and 12,003,630 bytes (price, discount, date,
quantity) at all three worker counts. Even a filtered price can still
refer to a full encoded buffer. The 120 MB first-touch hypothesis
predicts more faults than the total measured. The undecided-mask
hypothesis is right for the rows sent to the codec. The dictionary
check in quantity in particular does real work on those indices.

The 278M and 356M original instruction counts used different schedules.
A repeat with row logging under Callgrind gave 280M and 340M. At one
seat it tested 678,736 discounts, 2,964,284 dates, 5,328,545 quantities.
At eight it tested 2,864,524 discounts, 1,288,462 dates and 5,222,008
quantities. The sum grows only 4.3%. The mix and the shapes of the
masks that reach different compressed kernels matter. A count of
spare tests alone does not explain it.

## What changed

The planning run claims stretches at the largest outer page width
with a final remainder. Dense groups use actual group ends. Coverage
and mask state are installed on first use. Page ends themselves are
still known up front. A staggered page has at most two neighbouring
stretches. Each contributes its current survivors under its own lock.
The maker hands a subscriber the result only when all the pages it
asked for have landed. A partial page is sliced in compacted coordinates
before filtering. Each page participates in at most two slices per use.
The delivery cap no longer multiplies planning or page-filter work.

A single book prices test and open separately. The first available
projected field wins a cold tie in column traversal order. Independent
proofs run in parallel. A continuation with no independent work stays
in the take. A spare offer is considered after arming and rechecking
the ordinary queue. The predicted overlap is capped at the price of
the running test. Pay the expected rejected-row work, setup avoided
by an empty mask and ten measured handoffs before starting a spare.
A cold open uses the lattice prior of 3 ns per row. Two distinct
sizes let the book separate marginal work and fixed cost.

The host clock measures poll entry through take entry. Use the least
observed duration to discount interruptions. A first take samples each
kind. Later claims take at least ceil(10 handoffs / observed unit time)
and absorb a smaller final suffix. Tests, opens, emits and folds are
local continuations inside that measured stretch. Zone units retain
their supplied handoff cost.

One issuer orders group reservations, drops the bank lock to read and
publishes dear columns first. The cold order uses encoded bytes, then
measured column time. A contiguous bundle accumulates at least ten
handoffs of forecast work, folding a short tail into the final bundle.
All bundles of the earlier group enter the FIFO before the next group.
The final column packs, delivers all slices and drops the charge.
A dropped scan also returns any outstanding reservations. The estimated
charge is encoded bytes plus two views at element width (16 bytes for
variable width). It is a model of simultaneous input, decode and pack.

## Final counters

The first cursor scan after the embedded 0186e649 control in each
diagnostic process. Before is 1cd8d23c, after is 1ed83b19. Every
predicate ran 46 times before, 12 after. Counts are input/pass.
The spare logger was present in the first study above and on the
final cursor, not on the repeat baseline with getrusage.

| Workers | Version | ru_minflt | Requested B | Peak live B | Discount | Date | Quantity |
|---:|---|---:|---:|---:|---:|---:|---:|
|1|before|2691|45237716|13103390|591660/161649|3073809/465947|5274394/2425212|
|1|after|30|29781133|1104466|6001215/1637557|1637557/248078|248078/114160|
|8|before|3100|42523990|13382146|745404/203382|3321244/504004|4679560/2151767|
|8|after|349|29393616|2745434|6001215/1637557|1560230/236439|369343/169737|
|32|before|3709|30128644|13680849|2708939/740015|3847931/582834|2204681/1013606|
|32|after|1377|26402699|3075107|6001215/1637557|941061/142626|1461946/671574|

Final spare tests started at 1/8/32 seats were 0/0/2. Discount decoded
6,001,215 rows and price 114,160 throughout. Date and quantity decoded
their tested row counts after the change except at 32 where date decoded
979,991 rows. Its mask tightened before evaluation. Price, date and
discount returned the same encoded byte counts as before. Quantity
returned 497,356, 739,886 and 2,925,092 bytes respectively. The page
counts did not change. The first one-seat control in this final build
had 3,486 faults and 40,961,635 requested bytes. Later cursor scans
had 0 and 1 faults. Reuse matters but cannot by itself explain the
original loss. Fewer decisions, cheaper mask order and a shorter page
lifetime changed together. No hardware cache miss claim.

With the diagnostic hooks enabled, final whole-process Callgrind Ir
was 215.4M at one seat and 208.9M at eight. At eight, five spare tests
started, date saw 1,017,659 rows and quantity 2,036,300. A run just
before the local enqueue refactor without diagnostic hooks had 214.2M
and 374.9M. The extra instructions included 47M in indexed tuple
evaluation, 31M in AVX2 filtering and 23M in bitmap subset compression.
The thread order and elapsed-time samples under instrumentation vary.
There is no repeatable 8/1 instruction ratio. The native paired CPU
result below is the performance test.

With a discarding consumer at 8/32 workers, P-hits reserved at most
1,003,439,845 / 994,859,421 B of 1,073,741,824 B. The first five
reservations cost 923,463,348 B together. Additional live Rust heap
peaked at 276,197,777 / 451,990,657 B, excluding the pinned image
and the host's correctness retention. One grant per group, 18 grants,
18 reads, 288,641,363 bytes. These peaks are observations on the two
files, not guarantees on arbitrary decoder scratch.

## Checks

The five cursor tests passed with SCANDAL_CASE_COUNT=2000 against
Serial. The capped dense delivery test admits two of three groups,
then checks the exact order of every read and delivery on refill.
The generated_execution test separately passed 2,000 seeds, 6,250
variants, none skipped. Unbounded cursor Loom passed 158,974 taker,
1,024 sleep, 1,432 cancellation and 4 late-end schedules.

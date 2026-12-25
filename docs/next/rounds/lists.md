# Reading list elements after a parent filter

**Yes for bytes, no for a guarantee of few round trips.** Choose (b).
A list needs no API change if one leaf per parent is acceptable. To keep
one leaf per chunk and reserve its selected ranges before asking for them,
add one plan constructor, `Plan::selected`. Leave `Codec` alone. At 1%
we read 5,144 of 637,232 element bytes. Eight concurrent reads still took
11 element waves. At 50% the scan read 82% of the object in 49 waves.

## Choice before coding

Try (b). Keep the list in parent rows. Share an offsets and validity cell at the
parent chunk (D22). First try the existing API with a leaf per parent. The
batch already selects leaves, so a surviving leaf can name its element bytes
with `open` and `More`. This tests the dependency order cheaply. It risks a
slot per row, speculative offsets, and no advance memory check on `More`.
If those matter, specialize one leaf per chunk from the shared offsets and
the batch's parent mask. Return ordinary leaf inputs so D23 sees the exact
new span lengths before registration. Keep the result private to the batch.

* (a) Giving `decode` a `Step` works in principle, including for variable
  depth. It needs input ownership, retries and a memory check at a second
  call site. Today's projection visits one field at a time. Returning on
  the first missing field serializes sibling reads.
* (b) The format maps parents to physical spans. Only the scan can issue,
  bridge gaps or retain a value. For compressed pages shared across cuts,
  name each page once by cell identity (D30), then slice locally. Null
  parents can hide nonempty ranges. Skip those bytes and emit a null.
  Empty lists also need no bytes but stay valid. A list of structs names
  sibling spans together. A list of lists repeats the mapping after inner
  offsets arrive. Neither requires element evidence or core row addresses.
* (c) Step 6 delays opening. It does not pass a mask to `Codec::open`,
  and a shared open cannot take the first batch's selection as final.
  Even an output-only list needs a way to describe the selected bytes.

Cold dependencies are filter, offsets, elements. Offsets can travel with
the filter at the cost of waste on rejection. Once offsets and survivors
are known, expose **all** element spans together. Count issued bytes
including bridges, and separate concurrency limits from dependency waves.
Unknown expansion and decoded output still need accounting (D32). A
single huge list can exceed a soft budget even with exact span lengths.

## Prototype

`Plan::selected` takes an index cell, a codec and a synchronous function
from the typed index and a leaf-local parent mask to ordinary needs.
The batch replaces only its reference to the leaf once the index is here,
then goes through its normal stage grant and registration again. The
original slot serves other batches across a cut. The private codec gets the
index and mask before its needs. A later decode may ask for fewer rows.
No change to `scan.rs`, `evidence.rs`, host calls or the read registry.

The prototype uses a full batch mask for columns participating in any
predicate. D18 can evaluate a predicate on the whole batch, including rows
an earlier condition excluded. The selective case tested here is a list
projected after a predicate on a different column. The index can be
speculated. Resolving it never makes the payload speculative.

## Physical work

`crates/scandal-next/src/tests/lists.rs` runs the scan on a deterministic
simulated link. One worker, 1 GiB budget, object-store preset (30 ms,
one byte/ns), zero CPU cost. At idle take a wave, pay one latency, deliver
the reads in issue order at link rate, then step again. This counts groups
of concurrent reads, not individual requests or measured latency.

Seed 42, 10,000 parents, shuffled unique keys below a cutoff, lengths 0–16,
about one null in eight. A null may cover real bytes. The first wave
always fetched the 80,000-byte key and 80,008-byte offset/validity objects
together, **including at 0%**. All other reads are element bytes. The last
two columns count waves for the whole scan.

| Parents kept | Needed bytes | Gap bytes | Issued bytes | Element reads | Unlimited | 8 at once |
|---:|---:|---:|---:|---:|---:|---:|
| 0% | 0 | 0 | 0 | 0 | 1 | 1 |
| 0.1% | 368 | 0 | 368 | 9 | 2 | 3 |
| 1% | 5,056 | 88 | 5,144 | 82 | 2 | 12 |
| 50% | 278,584 | 242,888 | 521,472 | 387 | 2 | 50 |
| 100% | 557,856 | 79,376 | 637,232 | 1 | 2 | 2 |

The one-row baseline (`open -> More`) matched every byte, read and wave
count. Including the filter, it opened 1, 11, 101, 5,001 and 10,001
leaves. The chunk opened 1, 2, 2, 2 and 2. Peak tracked bytes were the
same (160,008 through 1%, then 358,592 and 637,864). These counters omit
slot allocations and memory backing coalesced gaps. In a separate run
with a frozen clock, the registry bridged no gaps. At 50% it issued
278,584 bytes but needed 2,313 reads and 290 element waves at width eight.
A dense scan with scattered holes is a poor fit for exact ranges alone.
A choice to fetch the enclosing span belongs to the scan.

## Limits and checks

* Direct payload spans go through `Slot::unreserved` and the stage grant
  after the offsets resolve. The baseline's `More` bypasses that check.
  Cells still charge on arrival, the first task can exceed its grant, and
  mask storage and exported arrays lack exact backing charges. This does
  not solve D32. The initial byte estimate excludes unknown payloads.
* One additional wave of ordinary needs is enough for a single offset
  level. A second level could use `More` inside the private open but would
  lose the second preflight. No nested predicates, unnest, lists of lists
  or lists of structs were tested.
* The oracle filters the original vectors and compares every ordered
  list, null and value. The tests also check issued bytes minus gaps,
  overlap, reopen counts and that a cut through 140,000 parents with a
  one-byte budget reads the index once. All three tests passed, including
  100 random cases alternating one byte and 1 GiB.
* Reproduce in the local Ohm environment with three jobs using
  `cargo +ohm test -p scandal-next --lib tests::lists -- --nocapture`.

## Structural Vortex list

Before enabling this layout, `structural_list_skips_element_chunks` failed
at the first scan with `Vortex column items` and `a vortex.list layout is
not supported here`. The writer emitted a real structural list. The existing
test for a list serialized inside one flat segment does not exercise this.

The new path in `crates/scandal-next-vortex/src/list.rs` accepts a structural
list over flat or chunked-flat children. The shared index takes offsets and
validity. Each element chunk is a cell so several parents or two batches
can name it. Positions used to select and slice those chunks are local to
Vortex. Each required chunk is decoded in full. Flat list segments still
take the existing path. Parquet was not attempted.

The writer split 2,048 parents into 16 chunks, with nullable lists, empty
lists and nullable i32 elements. The oracle compared against Arrow. The
common test host opens the footer separately. The counts below include
**all** scan reads afterward (keys, index and elements), excluding any bytes
already in the tail. No gaps were bridged.

| Parents | Reads | Bytes |
|---|---:|---:|
| None | 0 | 0 |
| Only row 0, a null | 15 | 26,604 |
| First 12 | 16 | 79,048 |
| Rows 137 and 1,031 | 17 | 132,548 |
| All | 29 | 808,524 |

This is a feasibility test. Planning walks all chunk descriptions and
declares a cell per chunk. The list can retain the pages it touched for
its entire scope. The whole index is read, and selected page cells charge
on arrival. For large Vortex files those are real costs. In the byte-span
version `Slot::deliver` searches the input list for each delivered span,
so the number of comparisons can also grow quadratically for scattered
parents. I would keep selection as a description of inputs, but measure
registration, delivery and page retention before adopting this implementation.

## Verification

* `cargo +ohm test -p scandal-next --lib -- --skip tests::cost:: --test-threads=1`
  passed 80 tests with the existing D23 test ignored. I left its status
  unchanged. No Loom, instruction counts or independent review.
* Ohm refused the shared registry cache for `custom-labels` even with both
  trust variables unset. For builds with that dependency I kept them unset
  and used `cargo +ohm -Zohm-defaults=no -Zfine-grain-locking test` with the
  same build and target directories and three jobs.
* `-p scandal-next-vortex --test differential list -- --nocapture` passed
  both the new structural test and the existing flat-list test. I did
  not run the rest of the Vortex suite.
* The repository gate `SCANDAL_CASE_COUNT=2000` with
  `-p scandal --test generated_execution generated_cases -- --exact --nocapture`
  passed seeds 0–1,999 (6,250 executions, none skipped). This separate
  suite does not exercise the new list path.

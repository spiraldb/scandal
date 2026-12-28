# Lattice planner

[Planner and owner requirements](../planner.md)

The inventory is **55**. There are 14 shared query and data concepts, 15 physical,
6 decision and output concepts and 11 execution concepts. Lattice, Facts, Goal,
Candidate, Placed, Id, Slots and Layout add eight. The element domain adds one.
Its representation is the resolved selection from scandal-next-list. The parent
goal retains its obligation while the same pending candidate awaits a mapping,
optional evidence or an exact test. A child selection changes decode coordinates.
Only a parent interval can change ownership.

Parquet exposes list parts for supported scalars and structs of scalars. A page
shares bytes between levels and values. Vortex's list layout declares offsets,
elements and optional validity as separate plans. Flat layouts and other readers
keep whole arrays. Both formats retain their normal footer and byte scopes.

## Work on generated files

Each cell gives **reads / bytes / codec decodes / Eval slots executed**.
The control projects every whole list from the same plan. Each scan starts
with a fresh Lattice after footer resolution. Bytes retained at open are free
to every query. The serial runner uses a constant clock. Work::Emit, mapping
decodes, opens and narrowing are outside the Eval count.

| Request on 32,768 parents | Parquet | Vortex |
|---|---|---|
| Whole lists | 1 / 231568 / 3 / 2 | 2 / 692720 / 3 / 2 |
| Nullness | 1 / 231568 / 1 / 2 | 0 / 0 / 1 / 2 |
| Length | 1 / 231568 / 2 / 2 | 1 / 203044 / 2 / 2 |
| Null or length test with length output | 1 / 231568 / 2 / 5 | 1 / 203044 / 2 / 5 |
| ANY, ALL, IN or contains, each | 1 / 231568 / 3 / 4 | 2 / 692720 / 3 / 4 |
| ANY, ALL or contains test with length output | 1 / 231568 / 3 / 7 | 2 / 692720 / 3 / 7 |
| Filtered UNNEST, first 32 matches | 1 / 231568 / 3 / 3 | 2 / 692720 / 3 / 3 |
| Sum of lengths or count of occurrences | 1 / 231568 / 2 / 3 | 1 / 203044 / 2 / 3 |
| Count of present elements | 1 / 231568 / 3 / 5 | 2 / 692720 / 3 / 5 |
| Whole list of pairs | — | 3 / 1166352 / 4 / 2 |
| Transform to the first field | — | 2 / 692228 / 3 / 3 |

The integer files use independent seeds. On these files a witness still
requires the element stream. With two separate four-element pages the
witness test reads just the first page. The equality test on zoned elements
reads only the second. In the generated 40,000-row Parquet page test the
IDs alone take 2,870 bytes. Selecting one list with those IDs takes 10,321
bytes in total. Parquet's shared levels explain why nullness saves decodes
even when a scan of every parent transfers the same bytes as whole lists.

## Regional planning on Parquet

[Planner](../planner.md) · [Physical work](planstep-work.csv) · [CPU samples](planstep-cpu.csv) · [Experiment](planstep.md)

The query fixes the guard fields, order constraints, direct pack positions,
root tests and entry predicates. Regions borrow matching dictionary splits,
including local part IDs when they share the initial bindings. A packed
Parquet chunk returns the page plan directly when the first data page covers
it. A page header can also reveal a different encoding or more pages, so the
byte-dependent description remains a keyed result.

A filter or direct pack uses the program's session and its bound test or
field names. A paid gather produces a selection. Projected codes and their
table meet in the pack. A Parquet page decoder supplies the checked entries
without a forwarding cell. The page and entries have different lifetimes
and memory charges. An unaltered type needs no cast. An all-true page mask
needs no filter. A null-producing expression and a nontrivial narrowing
still have to run.

Every region retains its own work addresses, coverage, current costs,
unfinished input positions and subscriptions. Layout writes the dependency
lists once into the eventual scope. A fixed leaf keeps its inputs inline.
A dynamic frame shares its declaration list and counter. Sparse selections
share a lazy fingerprint. The planner still constructs the concrete program
and slot lists for every release. Repeated arrivals can revisit eligibility
and placement. Distinct physical dictionary shapes and dynamic expressions
can require local binding. Grouped argument kernels still bind at release.

### Work at eight workers

The six checks compared ordered values or merged aggregates. Every answer
agreed. HP is 100 ClickBench hits files with 900 row groups. LP is lineitem
SF30 with 1,465 groups. LP at 50% emits 733 batches. The counts
include file-level decisions, empty groups and resumes.

| Parquet | Joined reads | Joined bytes | Codecs present / joined | Recipes present / joined | Planner turns | Allocations |
|---|---:|---:|---:|---:|---:|---:|
| HP 1% | 1,800 | 879,092,239 | 1,800 / 1,800 | 8,200 / 7,236 | 9,072 | 104,733 |
| HP 50% | 1,800 | 879,092,239 | 1,800 / 1,800 | 8,200 / 7,236 | 9,072 | 105,075 |
| HP LIKE | 1,799 | 418,153,108 | 1,799 / 1,798 | 9,996 / 9,929 | 12,666 | 178,441 |
| LP 50% | 734 | 16,870,413 | 734 / 734 | 8,073 / 8,073 | 4,422 | 112,819 |
| LP LIKE | 3,081 | 101,235,455 | 2,930 / 2,930 | 33,921 / 33,897 | 17,850 | 434,132 |
| LP sum | 3,028 | 65,117,450 | 2,930 / 2,930 | 30,763 / 30,949 | 11,896 | 487,083 |

Hits 1% averages 116.4 allocations, 24.2 selection clones, 25.1 work-table
operations, 0.04 transfer quotes, 10.1 turns and 8.04 successful values per
group. It performs no expression lookups after binding. LP LIKE performs
two lookups and one physical dictionary split across the whole scan. LP sum
still builds 40,282 candidates and reads 98 more ranges than present.

### CPU at eight workers

No query meets the 5% CPU limit. Hits 1% misses the 20–40 µs planning target.
Process CPU includes the readers. The delta compares medians from three
alternating pairs following warmup. The pair column gives the median of
the three individual percentage differences. Every individual difference
exceeds 5%. LP sum varies most, with individual differences of +14.0%,
+73.1% and +10.3%.

| Parquet | Present ms | Joined ms | Δ | Pair Δ | Planner ms | Planner µs/group |
|---|---:|---:|---:|---:|---:|---:|
| HP 1% | 1,985.8 | 2,117.0 | +6.6% | +8.0% | 140.5 | 156.2 |
| HP 50% | 1,943.4 | 2,150.5 | +10.7% | +13.1% | 149.1 | 165.6 |
| HP LIKE | 3,470.8 | 3,750.7 | +8.1% | +12.8% | 249.4 | 277.1 |
| LP 50% | 427.4 | 464.4 | +8.7% | +24.4% | 81.8 | 55.8 |
| LP LIKE | 2,304.0 | 2,623.8 | +13.9% | +12.5% | 455.5 | 310.9 |
| LP sum | 3,122.9 | 4,782.4 | +53.1% | +14.0% | 320.0 | 218.4 |

The planner columns come from a separate profile and sum worker thread CPU
inside `Lattice::next`. The denominator is input groups including those
pruned. Setup, splitting facts, core dispatch and executing recipes fall
outside that timer. Dictionary validation and assembly charge their consumer,
so comparisons by phase should combine decode, filter and emit. In the LP
LIKE profile those three medians sum to 1,558 ms for present and 1,329 ms for
joined. Planning alone costs 456 ms. Reducing recipe count leaves substantial
work in placing pages and resuming the frontier.

## Proofs and scheduling

A zone table retains its original coordinates. Its runs and conclusions
survive cuts. Literal comparisons use the joint possibilities for less,
equal, greater, NaN and null. Unsupported predicates can still need a
scalar walk. Tightening a direct inequality searches an endpoint order
and removes newly excluded zones. Rank can inspect surviving endpoints.
A table bought to exclude candidates can pay for several later reads.
When a file has already been divided, each side can credit only its live
rows. No order hint alone buys bytes.

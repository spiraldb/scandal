# Lattice planner

[Planner and owner requirements](../planner.md)

The inventory is **55**. There are 14 shared query and data concepts, 15 physical,
6 decision and output concepts and 11 execution concepts. Lattice, Facts, Goal,
Candidate, Placed, Id, Slots and Layout add eight. The element domain adds one.
Its representation is the resolved selection from scandal-next-list. The parent
goal retains its obligation while the same pending candidate awaits a mapping,
optional evidence or an exact test. A child selection changes decode coordinates.
Only a parent interval can change ownership.

Parquet open_apart exposes list parts for supported single-leaf lists. A page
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

# Planner CPU on whole tables

[Planner](../planner.md) · [Large scans and test results](join3.md) · [Counts and CPU samples](join3-scale.csv)

## Prediction and isolation

I expected rebuilding the source listing to dominate growth with file count.
I also expected some cost from unused schema fields and more contention as
workers shared the ledger. The core copied the listing outside the planner timer. The largest growing cost inside the timer was pricing all
the other regions’ live transfers under the scan gate.

The control is hits Parquet 1%, filtering WatchID and projecting RegionID.
The first 1, 10 and 100 files give 9, 90 and 900 groups. The width control
opens leaves 0, 6 and 8 of those same files. The other controls use all
105 columns. The worker control always uses the same 900 groups.
Counts preceded timings. Both builds use the same example harness and
Ohm release settings as [the paired scans](join3.md). One quiet session
contains both the merge of 96daddb3 and the changed planner. Each
configuration has a warmup and three samples alternating joined and
present. The unit is median summed worker CPU inside `Lattice::next` per
output group, including turns that resume work. This excludes setup,
core dispatch, splitting facts and running the recipes.

The `scandal-next-vortex` example `lattice` takes the hits Parquet directory,
`join-counts` or `join-profile`, and `one`. Both modes use the `join-counts`
feature. Set `JOIN_FILES` to the prefix length and `JOIN_WORKERS` to the
worker count. Set `JOIN_LEAVES=0,6,8` only for the three-column control.
The CSV labels the merged and current builds `pre` and `post`.

| Files | Columns | Workers | Groups | Merged µs/group | Current µs/group |
|---:|---:|---:|---:|---:|---:|
| 1 | 105 | 8 | 9 | 217.9 | 144.9 |
| 10 | 105 | 8 | 90 | 277.9 | 130.8 |
| 100 | 105 | 8 | 900 | 411.2 | 131.0 |
| 100 | 3 | 8 | 900 | 401.9 | 137.5 |
| 100 | 105 | 1 | 900 | 138.2 | 99.6 |
| 100 | 105 | 32 | 900 | 596.4 | 191.6 |

Every 900-group count returned 1,005,457 rows from 1,800 reads,
879,092,239 bytes and 1,800 codec calls. The new count used 8,136 recipes.
Cost no longer climbs steadily with file count. The width experiment does
not support unused fields as the main cause. Worker sensitivity remains.
**The 20–40 µs target is unmet even with one worker.**

## What grows

* A job copied 800 file names for eight scopes over a 100-file listing.
  It copies 100 now and shares the result until a scope changes the listing.
* One price snapshot copied 300 extents from 100 sources for one crossing
  range. It copies the one crossing extent now. A separate instrumented
  replay attributed 5, 232 and 302 ms of worker CPU to the original link
  snapshot at 1, 8 and 32 workers. These probes include measurement overhead.
* A spent map no longer causes a price snapshot for a forced test.
  Repricing the same occurrence 64 times used to spend two exploratory
  trials. Sampling the declaration keeps the trial decision stable.
* A filter on four groups of three leaves repeated 12 expression lookups
  after binding. It now repeats zero at both widths. Each root selection
  and its parts carry their bound IDs through the group and leaf runs.
* Sixteen dictionaries with the same code and value types used to split
  one predicate 32 times. The first matching split is shared. The residual
  keeps the physical input types and each region assigns its own part IDs.

The [work trace](join3-work.csv) uses `planner-work` with `join-counts`.
Both schema widths took 9,072 frontier turns for 900 groups. Eight workers
made 128,945 planner allocations with 105 columns and 128,577 with three.
The worker sweep held turns, leaves and evaluations fixed. At 1, 8 and 32
workers the number of price queries was 33, 36 and 62. Allocations rose
from 127,457 to 141,081 between the endpoints. The planner still revisits
the live selection, checks eligibility and builds layouts
as descriptions and exact results arrive. A live cut can detach a shared
slot index on mutation. The price snapshot still inspects local scope hits.
The worker comparison includes cache and scheduling effects. It does not
isolate a residual ledger lock cost.

## Proofs and scheduling

A zone table retains its original coordinates. Its runs and conclusions
survive cuts. Literal comparisons use the joint possibilities for less,
equal, greater, NaN and null. Unsupported predicates can still need a
scalar walk. Tightening a direct inequality searches an endpoint order
and removes newly excluded zones. Rank can inspect surviving endpoints.
A table bought to exclude candidates can pay for several later reads.
When a file has already been divided, each side can credit only its live
rows. No order hint alone buys bytes.

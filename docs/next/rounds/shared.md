# Shared file values

A DataFusion host passes a store to `open_with_store` or `open_in_with_store`.
DuckDB owns one per registration. Keep a store within one namespace and
access policy. Lance qualifies names with the host’s dataset URI. A listed
table without a host store uses one for the execution. No background work.

Counting reuse roles, six became five. Store and Recipe stay. Pin, its
Version trait, Binding and Run went away. Id distinguishes local cells from
physical cells in the weak slot map. Parsed splits the file from its binding.
Derived connects a lazy zone conversion to a slot on that file. DuckDB's
PlanCache, footer credit transfers, private zone caches on Bound and NextTable,
and the directory's pin on each discovered delete page are gone.

* A key uses the scope's Object, range, result and parser types, and a physical
  part when necessary. Numbers route discovery and disappear from the key.
  Both local timestamps must be a second old. DataFusion now checks validators
  like DuckDB, which already rejected weak ETags. Empty revisions share live
  work only on the same handle. Iceberg and Lance rely on immutable file names.
* Parquet and Lance retain parsed metadata. Vortex's lazy layout **and** its
  lazy struct type keep the deserializing session. Its entry resolves the
  postscript and keeps the schema and layout FlatBuffers. A bind recreates the
  lazy views. The session lifetime test failed with either view cached.
  Plans, mappings, widening, projected types and delete checks belong to each
  bind. Zone tables live on the physical file, filled on demand.
* A scope retains a sibling's slot while it uses it. Empty slots retry the
  store before inputs and before parsing. The store contains completed values
  only. File scopes keep local keys. Only shared misses use the root range
  registry. No slot, store or host billing lock nests inside another of these
  during publication. Retired values drop after unlock.
* Store and execution maps use worker-count partitions. GreedyDual ranks
  frequency times remake nanoseconds per byte above the eviction floor.
  One physical trip is split among its ranges. Inline children contribute
  their work, independent keys have their own cost. Under pressure the store
  compares the cheapest entries of the partitions, one lock at a time. Under a
  deliberately blocked shard, the 16-worker test completed 9,370 of 10,000
  hits on other shards. Same-shard hits can still serialize.
* Memory is soft. All shards share one budget. An empty store accepts even an oversized entry. Weights omit later zone
  growth and allocation overhead. Active references can outlive eviction.
  The directory still holds the delete layout while readers need it.

## Checks

Fresh bindings covered reordered and repeated files, replacement, restored
mtime, truncation, two Lance versions with changed nullability and two
Iceberg snapshots with a widened column and different deletes. Loom covered
two makers, a sibling retiring early, and insertion racing with release.
The gather generator ran 2,000 seeds with and without deletes.

| Repeated operation | Cold | Repeat |
|---|---:|---:|
| Parquet sparse row | index and page | page |
| Parquet page zones | both index ranges | 0 bytes |
| Absent key | one Bloom read | 0 reads |
| Sparse dictionary row | 3 reads, 70,992 bytes | 1 read, 62,624 bytes |
| Iceberg position deletes | 2 reads | 0 reads |
| Puffin or Lance bitmap | 1 read | 0 reads |

A dictionary embedded in an unsplit chunk saved no bytes. Only separately
addressable dictionary pages enter the store. The stored value is the
uncompressed physical page. Array construction and casts run after lookup.

## Repeat work

ClickBench, 100 local files, eight workers. Median reads / bytes over three
pairs, fresh store per pair. DataFusion reused its registration. DuckDB
rebound the query each time. DuckDB counts are from the build before the
final changes to discovery, loan callbacks and allocation of zone slots.

| Query | DataFusion Parquet, first → repeat | DuckDB Parquet, first → repeat | DuckDB Vortex, first → repeat |
|---|---|---|---|
| C0 | 200 / 8,044,543 → 0 / 0 | 200 / 8,044,543 → 0 / 0 | 110 / 6,611,168 → 0 / 0 |
| C6 | 211 / 8,515,408 → 11 / 470,865 | 207 / 8,369,497 → 11 / 470,865 | 110 / 6,611,168 → 0 / 0 |
| C2 | 1,784 / 92,357,627 → 1,584 / 84,313,084 | 1,784 / 92,357,627 → 1,584 / 84,313,084 | 346 / 67,504,412 → 217 / 60,893,316 |
| C23 | 407 / 282,025,129 → 221 / 272,802,479 | 540 / 439,092,562 → 332 / 431,256,221 | 938 / 379,677,540 → 792 / 374,625,588 |

C2 on Parquet saves exactly the footer reads. The same counts held at
3f345a828. The separate sparse tests above establish the additional savings.
C23 stops at a limit. With simulated delay DuckDB Vortex dropped from 566
to 434 reads but rose from 655 to 681 decimal MB on repeat.

## First bind and scan

DataFusion's local open now takes the runtime's worker count when available.
Tracing the comparison exposed 12 reads of cgroup files per bind from asking
the OS again. The session-aware open already takes the partition count.
A one-worker C0 exercises file discovery and lookup. C2 also passes data
pages through the file-local range map. These are whole first queries with
a fresh store on every iteration. They include planning and decoding.

Both builds used Ohm release, LTO off, 16 codegen units. From
`/mnt/nvme/sn/bench/s2`, `bash revised-hot C0 1 6 100`,
`bash revised-hot C2 1 1 100` and `bash revised-hot C2 8 8 50` run
`python3 ../../ab.py -w W -- ./before ARGS -- ./revised ARGS`.
ARGS are `hot.sql hits=FILES --only QUERY --engines cursor --partitions W --reps N`
with the first six, one and eight Parquet files respectively. The baseline
is 3f345a828.

First-run CPU ratios against that baseline were 0.997 for C0, 1.006 for C2
and 0.990 for eight-worker C2. Reads and bytes matched in every round.
There is no measurable CPU change. Eight-worker elapsed ratio was 1.064
(range 1.030–1.584), so equal latency is unproven. On 100 files both answers
matched DataFusion's own Parquet reader. Only targeted tests and the covering
generator ran. The interrupted timing sweep was dropped.

## Second review

* The two-group Parquet regression read 12 of 12 pages per group warm.
  Both scans now read one. Only tree-level zones can repeat the footer.
* Lance lists dataset-qualified names. A different root with identical
  manifest, data and delete names gets its own cold reads. Unversioned
  handles at different ordinals share neither ranges nor parse results.
* The store uses the format weight. Shared slots no longer bill gather
  after publication. Two gathers with a one-byte bank parse one layout.
  Unstored layouts and live references after eviction can exceed the budget.
* One Sources table replaces the parallel execution lists. Files still
  needs names before pinning for bind diagnostics. Reads check the pin
  directly. Removed local numbers from Recipe, the nested raw dictionary
  hold, and the zone cell returned to optimizers. Catalog is test-only.
* The standalone four-group Bloom expectation also failed before this
  change. All nine evidence tests passed with the integration fixture
  from 99bd48beb. At 100 µs the filter still pays after three misses.

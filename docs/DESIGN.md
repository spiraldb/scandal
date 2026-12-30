# Scan engine design

ScanDAL splits columnar scanning across three strict boundaries:

- **Formats** describe physical layout, dependencies, evidence, legal split points, and pure synchronous decoding.
- **ScanDAL** decides which optional work to perform, in what order, how far to refine, how much I/O to keep in flight, and when to decode.
- **Hosts** supply workers, I/O, memory limits, and a monotonic nanosecond clock.

The scan core (`scandal-core`, `scandal`, `scandal-list`) starts no threads, tasks, timers, or runtimes and performs no I/O.

## 1. Declarative plans and cells

A format lowers a file, directory, or table snapshot into a typed, immutable `Plan` tree (`Plan<true>` for tables of rows; `ColumnPlan = Plan<false>` for columns and nested fields):

- **Directories and concatenations:** `Directory` assigns disjoint sparse address ranges to files even before footers reveal exact lengths, spacing files by `Directory::STRIDE = 1 << 40` in a flat `u64` address space (capped by `Directory::MAX_FILES`, with `u64::MAX` reserved as the maximum exclusive row end). `RowSet` adapts across six representations (`Empty`, `Range`, `Runs`, `Bitmap`, `Roaring`, `Indices`) whose cost scales with range count rather than numeric span, avoiding file prefixes on every set operation while keeping file opening lazy. `Concat` supplies row ends and resident or lazy children; empty `Concat` children keep their physical index for input lookup but are omitted from stretch/page intersections so zero-length pieces never stall coverage counts.
- **First-class structure:** `Struct`, `Dict`, `List`, `Validity`, and `Deletes` appear directly in the plan tree rather than being hidden inside opaque decoders. Deletes exclude rows without renumbering physical addresses so child statistics stay valid in child coordinates.
- **Deferred layout discovery:** An `Unopened` node requires opening a description before scanning; a `Packed` node carries a self-describing payload (such as a page index) that stays unread until selection reaches it; `Plan::with_refine` lets a coarse node offer a finer page layout that the scheduler chooses only when refining beats reading the coarse chunk.

Metadata parsing and shared inputs are expressed as `Cell<T>` values:

- A `Cell` names byte `Span`s or other `Cell`s as inputs. Its synchronous recipe returns `Step::Ready(value, weight)` or requests further prerequisites with `Step::More(...)`.
- Resolution checks for cycles before entering a shared maker.
- A `Codec` opens a leaf’s inputs once and decodes a `Run` of selected rows across compatible leaves, declaring whether cuts inside a leaf are cheap (`Cuts::Anywhere`) or require whole-page decoding (`Cuts::Whole`), plus optional independently skippable blocks (`Codec::block_end`).
- Scopes bind local object numbers to `(name, revision)` pairs at declaration before flattening, so an unused `Plan::holding` on an ancestor cannot redirect a shadowed child’s read. Shared inputs survive while their declaring scope (`Plan::holding`) or active consumers hold them. Retained bytes (`Plan::holding_bytes`) satisfy later reads, including suffixes of longer spans.

## 2. Query binding

`Scan::open` binds a `Query` to a `Plan`:

- `rows`: optional `RowSet` restricting visible physical addresses before filtering.
- `filter`: exact Boolean predicate; rows where it evaluates to `false` or `null` are excluded.
- `emit`: column or computed projection, scalar/grouped/`DISTINCT` aggregate, or `UNNEST`.
- `ordered`: whether output batches must follow address order.
- `wanted`: `All`, `First(n)`, `Candidates(Vec<Advice>)`, or `TopN`.

`Advice` carries monotone runtime predicates (such as hash-join bounds or Top-N cutoffs) that may tighten during execution. ScanDAL snapshots every dependency, including predicates returned by a live source. It polls source generations and unversioned scalar bounds, rebuilding advice only on change. A scheduler revision check reads one atomic counter. A missing bound, an error obtaining the snapshot or a fallible expression leaves every candidate eligible. Because the host rechecks advisory candidates, a host using `Candidates` owns its final row limit; an exact `First(n)` scan ends as soon as its prefix holds enough survivors.

A strip takes one reading of the live sources shared by its tests and output. It binds the resulting expressions to their uses, including element and post-filters, aggregate keys and measures. An independent projection batch may take its own reading. Retries reuse the same reading. An exact expression reports a failure only if rows reach it. Independent hints can tighten between planning turns and after delivery of a page. Top-N requires stable order keys.

An expression's field masks describe what it needs, including fields below list elements. `Fields` binds each requested struct path to its ordinals, nullable ancestors and column slot. Its `Input` assembles columns in schema order. The expression determines output order.

### Schema evolution

Each file binds when its schema becomes available. At every struct, including the root, the table selects siblings by ID or by storage name. An authoritative ID never falls back to a reused name. List elements, fixed-size list elements and map keys and values have fixed roles. Their children bind in turn. A missing field supplies a constant in its parent's coordinates. Parent validity still masks it, so a default cannot make a null struct present.

The mapping reuses unchanged subtrees. Struct children, concatenations, packed pages and refinements apply it on demand. Lists keep their offsets and sizes, dictionaries keep their codes and promotions act on values. An indivisible array uses the same child ordinals and constants at decode. Row counts, addresses, deletes and input lifetimes are independent of field order.

Evidence follows the same path from logical to physical ordinals. A constant has no physical path. Bounds widen into the target type and membership probes use physical literals. A validity stream stored with each leaf follows the projected descendant. Formats with leaves in several files declare how the streams align before the engine applies value conversions.

`Conditions` splits the exact filter and each hint separately. It combines compatible interval bounds within each expression and preserves the evaluation order required by fallible conjuncts. The condition that evaluates rows also interprets evidence. Strips track the evidence ranges they intersect. Each range owns its tables and pending input handles until its last strip retires or a limit cuts off the remaining strips. The predicate walk reports possible outcomes for proofs and restrictions for estimates.

`UNNEST` binds conditions against the element schema. Zones can exclude element positions before decoding. Offsets and sizes map surviving positions back to parent occurrences, including overlaps. Each strip shares one snapshot of the expansion between counting outputs for a limit and projecting the virtual rows. Both honor parent validity, the null and empty list policy, and the post-filter. A batch carries its physical parents and run ends together in `Positions`. Run ends repeat those positions across the surviving elements, including when a host batch boundary splits a list.

Scan, Gather and dictionary materialization request enclosing flags and known child inputs together. The decoder keeps parent positions through scalar fields and combines the masks. Only visible rows can supply list boundaries or dictionary codes. A null list repeats the previous boundary and contributes no elements.

## 3. Evidence lattice

For each filtered column path, runs of rows track a `Domain` of remaining possible values — lower and upper bounds, null and NaN presence flags, and dictionary vocabularies — evaluated under three-valued SQL `Truth` collapsed only at the `WHERE` boundary.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/evidence-lattice-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/evidence-lattice-light.svg">
  <img alt="Evidence lattice and time-based cost model" src="assets/evidence-lattice-light.svg">
</picture>

Every source of pruning or metadata feeds the same lattice in any order:

- **Zone maps (`ZoneTable`):** min/max bounds with exact attainment flags (`min_exact`/`max_exact`), `null_count`, `nan_count`, and exact `sum`. Under `FloatOrder::Ieee754`, equality and ordering comparisons against non-NaN literals falsify zones without `nan_count` (treating `±0.0` as equal), whereas `!=`, `TotalOrder`/`Canonical`, and proving a comparison true require `nan_count == Some(0)`. `FloatOrder` is supplied per host.
- **Membership exclusion (`Evidence::Membership`):** Bloom filters, dictionary vocabularies, and hash-bucket proofs that can exclude equality or `IN` clauses.
- **Dictionaries (`ColumnPlan::dict`)** hold an exact entry mask for each eligible condition and generation. Evidence uses the mask to judge the domain. If codes are needed, each page indexes the same mask and handles null codes separately. The scan's entry cell also retains projected values with their memory charges. Slices of an opaque page share results within that page.
- **Sort order (`Evidence::Sorted`, `Evidence::FieldOrder`):** enables logarithmic zone-gallop and key search for ordered `IN` lists inside `Scan` (`condition/keys`), reusing visibility, deletes, and residuals for both ordered and unordered scans.
- **Candidate indexes (`Evidence::Index`):** snapshot-verified candidate or exact row sets for bound predicates. An attached index must match the file scope’s `(name, nonempty revision)`, uses pre-delete zero-based local positions, excludes `coverage - candidates`, proves only its bound conjunct on exact hits, and is skipped if stale or unversioned.
- **Dynamic advice (`Advice`):** monotone join and Top-N bounds that invalidate cached proof generations as they tighten.

Nulls, enclosing parent validity and deletes use the same physical coordinates. A physical child's null counts say nothing about whether its parent struct is null. A format that accounts for every enclosing struct in its statistics, as Parquet does for non-repeated leaves, declares this with `ZoneTable::including_parent_nulls`. A fallible conjunct must follow every conjunct written before it. Single-column and dictionary proofs cannot decide it. A membership witness can stop the rest of a list when no other use or fallible expression needs those elements.

A failed optional evidence read leaves the exact filter responsible; a failed required input propagates its error to every subscriber of that read.

For pre-execution host planning, `Cardinality` (`Exact(u64)` vs `Estimate(u64)`) estimates surviving rows and distinct counts from resident `ColumnFacts` (null counts and integer/date/decimal intervals, combining same-field constraints and using a 20% prior for unknown predicates). Measured distinct counts add across zones only when bounds prove disjoint domains; overlapping discrete intervals subtract `min(smaller_pop, intersection_width)`, and non-discrete overlaps assume the smaller set recurs. Deletes downgrade physical counts to estimates, sampled endpoints never prune or prove whole-table bounds/nulls/uniqueness, and `2^40` directory address slots are never conflated with physical record counts.

## 4. Time-based cost model

Every optional decision is priced in one unit: **nanoseconds**.

- **Live link model (`Link`):** fits round-trip startup latency and transfer rate online from host-supplied nanosecond timestamps on completed reads, aging older waves and replacing the initial `LinkEstimate` after a few completions.
- **Step pricing (`Trip`):** charges transfer bytes at the link rate, CPU time divided across active workers that have spans to work on, and remaining I/O wait shared across undelivered strips.
- **Strip ordering (`Test`, `Order`):** orders tests ending in delivery, charging each shared input at its first use. Page survival weights fixed costs; row survival weights per-row work. With disjoint inputs and equal row and page survival, tests sort by cost per cut; otherwise each test inserts at the cheapest legal position while keeping fallible evaluations behind their guards. Measured advice is inserted only when it lowers cost or a trial earns a place. The scheduler commits the first action and reconsiders as answers arrive.
- **Pricing optional proofs and refinement:** a proof is priced against the same strip continuation. Rejection saves work through its test (or through delivery for an omitted test); acceptance removes the test while leaving other users to pay their own inputs; a miss leaves exact work with already-bought inputs paid. A shared table spreads its cost across remaining uses. A finer layout (`with_refine`) must beat the coarse read including the cost of fetching the finer addresses.
- **Speculative read-ahead and exposure window:** when a winning trip still exposes wait time and spare read slots/memory exist, companion reads may ride in parallel. Bytes may be fetched ahead of a decision; decoding waits until the decision settles. Speculative read-ahead keeps its own survival-and-exposed-wait rule separate from per-strip pricing (`finish.rs`) because files and strips are discovered gradually rather than known up front, and a row’s chance of reaching Top-N is distinct from a strip’s chance of being read. The exposure window starts at one independent stretch per worker for filters, limits and Top-N. An undecided test occupies one slot. A settled projection at the head counts its independent full batches of surviving rows up to the worker count. While workers still need work, independent reads can share the first trip up to the link’s latency times bandwidth. File descriptions use reader slots. Pending and skipped advice leaves projected keys eligible alongside payload. Keys already decoded or proved, and private resident arrays, can run first without another read. Each settled stretch with work doubles the window even if no rows survive. Late advice that wastes a speculative stretch halves the exposure reached, with the worker count as the floor. The earliest unfinished delivery and its dependencies can cross the window and borrow memory so a shared page cannot block progress. On object stores with known file lengths, the initial suffix read can widen up to each file’s share of the remaining first-trip transfer budget (while local files keep the 64 KiB suffix).

## 5. Scheduling, strips, and execution

```mermaid
flowchart LR
    U["Unopened file / group"] --> C["Catalog & resident evidence"]
    C -->|"Proven false"| D["Drop & withdraw reads"]
    C -->|"Unresolved / true"| S["Install strip grid"]
    S -->|"Filter tests & proofs"| T["Stretch settles"]
    T -->|"All users of page settled"| P["Decode projection union"]
    P --> O["Deliver batch or aggregate partial"]
```

- **Work distribution (`Cursor`):** keeps ranges of runnable work and worker seats without a global execution lock. A worker claims a prefix of a range and republishes the tail; work waiting on inputs subscribes to their `Slot`s and frees the seat for other work. Workers favor steady roles (frontier, CPU, I/O) guided by queue lengths and drain speeds. Resident catalog zones are judged together before publishing Describe/Visible gates so pruned groups do not wake and park idle workers. A file’s work is divided across idle seats (`shares`) only when an extra worker saves more than dispatch plus extra batch handoff costs without repeating any read or decode — checked once at file description on requested rows and again after filter settlement on surviving rows — and splitting a stretch or output piece must beat dispatch, assembly, and host-return CPU (with shared page tests indivisible).
- **Strips, stretches, and slots:** a `Stretch` covers a row range whose filter decision can settle independently. A `Slot` has one maker and arbitrarily many subscribers. Intersections link each stretch to the pages it needs:
  - A shared projection page opens once all stretches using it have settled, decoding the union of their surviving rows. When a stretch begins projecting, its surviving `RowSet` moves out of mutable filter/advice state into a once-initialized `Projection`, so late advice or a neighbouring stretch sharing a page cannot mutate those survivors by construction.
  - A page read for a filter also supplies output if projected.
  - A settled, unshared primitive page can compact out rejected rows while sibling columns are still arriving.
- **Ranking, `LIMIT`, and Top-N:** prefix ranking joins decisions in address order and withdraws later demand once the limit is met (a dense unfiltered prefix avoids constructing later groups). Ordered handoff is a separate join; batches carry addresses and sequence numbers. Top-N visits promising zones first, tightens local winner cutoffs as dynamic advice, and merges final ties.
- **Aggregates** emit partial states for the host to combine. All lanes of a strip share one snapshot of the keys and measures. An unordered scan accumulates per seat. An ordered scalar scan passes one accumulator between workers in strip order, merging file statistics at the same turn as decoded rows. The bound aggregate function defines arithmetic and partial types. `AggRequest::reduction` identifies the operations ScanDAL can specialize, including the host's NaN policy and sum width. Other functions use their bound accumulator. Counts, extrema, wrapping sums and sums whose every prefix fits can use reordered partials. Checked overflow and floating-point rounding can make even adjacent partials unsafe to combine. A single fold checks that statistics cover every row in order and include the effects of enclosing validity before answering eligible measures without decoding data pages. A stored sum must preserve the requested arithmetic, and floating-point sums require the values.

- **Conditional measures** share one mask per distinct predicate in the batch, using the filter kernels on decoded inputs and dictionary codes. If every scalar measure ignores nonmatches, the scan can filter on the union of their predicates and remove a common guard. Input limits, possible predicate errors and order-sensitive floating sums prevent this rewrite. Group keys see every survivor, even when no measure selects it. For `SUM` with `ELSE 0`, any false or unknown condition contributes a zero to its group. Empty input and groups containing only matching nulls retain the SQL null sum.

### From pages to typed columns

A codec can always return an ordinary Vortex array. ScanDAL binds the use of each column once. A projection can keep a dictionary page encoded until export. A comparison of two integer fields or a checked sum without a dictionary kernel can share decoded values before a page is split among consumers. The sum uses the same accumulator as a plain array. Grouping by code and evaluating a predicate once per dictionary entry need the codes and the shared entry table.

The engine owns the typed output buffer. Each column appends its page fragments in batch order, so page boundaries can differ across columns. A [destination](FORMATS.md#writing-selected-values) advances through source rows under a page-local mask and appends one value per set bit. Its output position is the length already written. The format decodes runs or blocks. The engine checks selected indices, looks up entries and converts to the destination type as it writes. For example, an Arrow Decimal128 column can receive narrow dictionary values directly, without a batch of codes or a second pass to widen them.

Validity travels with the array or its enclosing plan. Packed indices represent present rows. Missing codes or null entries use the ordinary dictionary path, which preserves both sources of nulls. Arrow hosts give `ScanArrowExt::export_struct` the target fields. Columns needing unsupported conversions or validity handling use the session's Vortex exporter.

## 6. Pull-read protocol and `seam::Load`

```mermaid
sequenceDiagram
    participant W as Worker seat
    participant S as Scan
    participant R as Host reader
    W->>S: Latch wake, call worker.step(now)
    S-->>W: Output(Batch) | Continue | Idle | Done
    R->>S: Latch reader wake, call scan.next_read(now)
    Note over S: Drop cancelled needs, coalesce same-revision spans, charge Memory
    S-->>R: Some(Read) | None
    R->>S: read.complete_timed(sent, now, result)
    Note over S: Update Link, fulfill Slot(s), wake waiting seats
```

1. Create at most `Config.workers` live `Worker` handles (one seat each). Latch notifications before stepping or pulling reads.
2. Call `Scan::next_read(now)` only when a read can actually start. Pending requests carry no read-buffer charge until pulled; at pull time ScanDAL drops obsolete needs, coalesces adjacent spans of one object revision, charges `Memory`, and issues a `Read` token. `Config.reads` caps concurrency; `Link` and queued work decide how much of it to use.
3. Complete each `Read` once with bytes or an error. Dropping an uncompleted token returns still-wanted ranges and releases its charge. Read slices retain their charge; decoded output stays charged through handoff.
4. `Scan::more_reads()` estimates how many reader calls are worth scheduling; `ReaderQueue::fill` tracks queued calls until they start. A miss in `next_read` and any call to `more_reads` arm the reader wake; recheck after steps and landings.
5. Wake callbacks (`notify`, `ring`, `reader`) must not re-enter the scan. Cancellation, failure, and completion are shared across seats. An unwinding host callback closes the live scan before resuming unwinding; dropping `Scan` cancels unfinished work, and late reader completions finish safely.

For bind-time footers and table listings, `seam::Load` uses the same `Read` token and charges physical bytes from pull through the last surviving slice. Pass `Load::with_bank` to share the host pool; only required inputs can borrow and only when no other read of that load is in flight.

## 7. Memory, caching, and measurements

- **Soft shared `Memory` bank:** scans in a host pool share one bank. Decode admission estimates new bytes, actual buffers hold the credit they retain, views share backing credit, and queued output counts until handoff. Each active client may overdraw for its earliest unfinished delivery and transitive dependencies so scans do not deadlock; a paused client cannot hold another client’s borrowing right. On refusal, a worker discards the work and retries after a refund or promotion. Host arrays may outlive handoff, so limits are soft.
- **Cross-scan `values::Store`:** caches completed keyed metadata (footers, page indexes, dictionaries, delete pages) across scans under one evictable budget, ranking entries by remake time saved per byte with frequency and aging. Direct reads and results no larger than their physical range enter immediately; larger expanded byproducts (such as embedded dictionaries) enter immediately only within the trip-avoidance budget and otherwise record only their key on first make (admitting on second make) to prevent RSS spikes on one-shot scans. No slot, store, or billing lock nests inside another during publication, retired values drop after unlock, and eviction compares shards one lock at a time.
- **Accounting (`Scan::stats` and `counters`):** read counts and bytes include issued reads that later failed or were dropped. Bridged gap bytes, overlapping bytes, withdrawn needs, in-flight bytes, pending bytes, abandoned post-teardown bytes, shared-bank peak/debt, page decodes, and files visited are tracked separately. `files_excluded` can overlap `files_opened` (catalog plus footer exclusions), `store_hits` counts execution-time shared-store hits only (not bind or scan-local slot reuse), worker counters publish on poll return, and the `counters` feature adds per-column, advice, and reduction detail (`test_1..` are 1-based conjunct indices in delete/required/dynamic order sampled on the first stretch).

## 8. Physical positions and `Gather`

A physical position identifies a file and physical row within the `Directory` bound at open time. Deletes leave holes without renumbering. A saved position remains valid only for the same ordered file names and revisions; overwriting files in place is unsupported.

SQL exposes a position column only when requested. Literal position predicates restrict `Query::rows`. Both DataFusion (`PositionJoin` / `Take`) and DuckDB (take operator and `scandal_take_*` table functions) rewrite bare inner equalities on a bound position column into `Gather`.

`Gather` is a separate operator from `Scan` because unioning announced batches into a full-file scan delays the first batch behind full planning and retains excess decoded memory. It shares reads and decodes across announced batches of arbitrary positions. Complete aligned resident columns share a scatter map; gaps, partial coverage, and deletes go through the plan, expanding only to codec blocks (`Codec::block_end`) wanted by announced users within available credit. Deliveries preserve duplicate input positions and report missing input ordinals.

## 9. Host bindings

- **DataFusion (`scandal-datafusion`):** partitions poll one shared `Scan`. Local reads run on Tokio blocking workers that loop while reads remain wanted, reusing one file handle per file and re-checking its revision after each read. Remote reads use `object_store` futures with revision checks. Scans share a `Memory` bank keyed by the task memory pool. Dropping the last unfinished partition stops reads; a late partition can resume only if no batch has left the scan.
- **DuckDB (`scandal-duckdb`):** uses DuckDB’s `FileSystem` and a `Memory` bank keyed by its buffer manager and memory limit. Local pipeline workers pull reads inline; remote reads run on DuckDB’s `AsyncPool` (or inline if no async threads exist). Blocked pipelines resume via DuckDB’s interrupt state; global teardown drains the executor before releasing files.

See [`HOSTS.md`](HOSTS.md) for host integration details and [`FORMATS.md`](FORMATS.md) for the format author guide.

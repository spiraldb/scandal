# Optimizer rules

A scan skips only work it is told about. Leaving an aggregate, a limit, or a computed projection above the scan forces it to decode rows the parent discards, and without join keys from the [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") the scan reads rows that cannot match.

An optimizer should recognize eligible shapes and pass them through `Query` without pricing the scan. We choose execution per file and per batch at run time from encodings and metadata [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."), answering whole files from metadata or dropping local grouping once keys prove nearly unique. Decline a rewrite when the host cannot express the shape faithfully or pushing could change results or errors.

## Rules in build order

| Rule | What it looks for | What ScanDAL can do |
| --- | --- | --- |
| Filters | `WHERE` or row-position predicates above the scan | Prune files and pages, and skip columns for rejected rows |
| Column and subfield pruning | Columns and struct or list fields observed above the scan | Skip reading and decoding unused columns and nested fields |
| Runtime join filters | Hash join above a scan, plus eager multi-partition probes | Prune files, row groups, pages, and rows from published bounds |
| Aggregates and `DISTINCT` | Ungrouped aggregates, `GROUP BY`, or `SELECT DISTINCT` above the scan | Answer files from metadata, or aggregate and group on encoded pages |
| `LIMIT` and `OFFSET` | Constant row cap or dense slice above the scan | Stop once enough rows survive, or skip dense prefixes directly |
| Top-N and grouped Top-N | `ORDER BY ... LIMIT` above a scan or grouped aggregate | Visit promising ranges first and tighten a pruning cutoff |
| Computed projections | Scalar `SELECT` expressions over scan columns | Evaluate expressions on encoded values before host export |
| `UNNEST` / `explode` | Depth-1 list expansion and its surrounding filters | Filter and prune elements directly while keeping parent columns run-encoded |
| Clearing rules | Renames, repeated expressions, left-join counts, semi-joins, or competing host rewrites | Expose underlying scans so pushdown rules can match them |
| Position joins and gathers | Inner join on virtual row position, or explicit row-index gather | Fetch requested addresses while sharing decoded pages across batches |

Estimate rows and distinct values after the predicates ScanDAL owns from resident metadata, letting the host estimate remaining predicates against that output ([Planner estimates](../internals/estimates.md)). Advertise proven output sort order, with direction and null placement verified across file boundaries, so the host can drop redundant sorts.

Start with filters, column pruning, and estimates: metadata pruning and unread-column skipping pay off immediately, and settling filters unlocks limits, Top-N, and aggregates. Add runtime join filters next, because joins dominate analytical workloads while keeping the join in the host limits correctness risk.

Add aggregates and `DISTINCT` once the host merges partial states across and within batches. Follow with `LIMIT`, Top-N, and computed projections, leaving `UNNEST`, clearing rules, and position joins for last.

## Operators that move into the scan

A rule removes a host operator only when the scan and any retained final operator reproduce its effect. Check each rewrite for these hazards:

- **A residual predicate.** It blocks limits, ranking, and aggregation, and its inputs cannot be pruned. Column pruning, computed projections, and `UNNEST` can still move when inputs, evaluation order, and errors stay intact.
- **A row-changing operator in between.** A filter, limit, join, or sample alters the input unless the rule absorbs that exact filter or input slice too.
- **A fallible expression.** Moving it ahead of a guard, into a cutoff, or onto rejected rows can add or hide an error.
- **An incompatible request.** `UNNEST` cannot combine with aggregation or Top-N, and `Candidates` cannot combine with `First`. Validate with `Query::dtype`.
- **A volatile expression.** Functions like `random()` depend on call count or order, so dictionary evaluation or skipping rows changes the result.

Each rule maps an operator onto `Query` ([Describing a query](../reference/host-api.md#describing-a-query)). Type and function eligibility lives in [DataFusion](../reference/datafusion-pushdown.md), [DuckDB](../reference/duckdb-pushdown.md), and [Polars](../reference/polars-pushdown.md).

| Plan shape | `Query` request | What the host still does |
| --- | --- | --- |
| `WHERE` or row-position filter | `filter`, or `rows` for positions | Nothing for exact conjuncts. Evaluates unpushed or inexact conjuncts. |
| Column and subfield pruning | `emit: Emit::Project`, or `UnnestSpec::output_fields` | Nothing (ignore unobserved `UNNEST` element fields) |
| Computed projection (`SELECT expr`) | `emit: Emit::Project` | Nothing if all expressions push and bindings match. Evaluates residuals or aliases. |
| `LIMIT` and `OFFSET` | `wanted: Wanted::First(limit + offset)`, or `rows` for dense slice | Nothing for one exact global slice. Otherwise slices once across partitions. |
| Top-N (`ORDER BY ... LIMIT`) | `wanted: Wanted::TopN` | Sorts candidates, breaks ties, applies `OFFSET` and `LIMIT` |
| Ungrouped aggregates | `emit: Emit::Aggregate` with empty `keys` | Merges scalar partials and finalizes, optionally inside the scan operator |
| Grouped aggregates and `DISTINCT` | `emit: Emit::Aggregate` with `keys`, empty `measures` for `DISTINCT` | Merges partial states or deduplicates keys across and within batches |
| Grouped Top-N (`GROUP BY ... ORDER BY key LIMIT`) | `emit: Emit::Aggregate`, `wanted: Wanted::TopN`, `complete: false` | Merges partial states by key, then sorts and slices |
| `UNNEST` / `explode` | `emit: Emit::Unnest` | Nothing for depth-1 expansion. Runs unpushed filters and deeper expansions. |

```text
Before:                                After:
Aggregate(Final, GROUP BY status)      Aggregate(Final, GROUP BY status,
  Repartition(Hash(status))              aggr=[merge_count(a0), merge_sum(a1)])
    Aggregate(Partial, GROUP BY status)  Repartition(Hash(status))
      Scan(orders)                         Scan(orders, emit=Aggregate(
                                             keys=[status],
                                             measures=[count(*), sum(amount)]))
```

### Limits

`Wanted::First(n)` counts surviving inputs before aggregation and passing elements after `UNNEST`, so never cap aggregate results with it. Set `ordered: true` and consume batches in sequence order for an ordered prefix. Remove the host limit only when one exact scan enforces the same global slice. Otherwise request `limit + offset` (checked for overflow) and slice once across partitions. Fold an offset into `rows` only on an unrestricted, unfiltered dense prefix.

### Top-N

On `TopN`, match the host's direction, null placement, and float order, and emit every sort-key input. Set `complete: false` whenever boundary ties matter: for `ORDER BY a, b LIMIT 10`, if only `a` pushes, every row tied on the tenth `a` must reach the host so it can compare `b`. Stable sorts must also preserve input order through the final sort.

Push grouped Top-N only on a leading prefix of plain, non-floating grouping fields when every group reaches the sort and discarding worse groups cannot hide aggregate or host errors. Decline it under `HAVING`, which can drop groups that won the cutoff and leave fewer than *K* qualifying groups.

### Aggregates

For an unrestricted scalar aggregate with `Wanted::All`, try `Query::metadata_partial` before opening a scan. If it has no answer, open the scan, merge all scalar partials, including the identity that an empty input produces, and finalize once.

An aggregate can absorb an exact input slice through `rows` or `First`, while output limits stay above the final aggregate. Carry distinct arguments as extra grouping keys and deduplicate by the original group before finalizing. Lower a measure's `FILTER` to a guarded input rather than `WHERE`, preserving groups and sibling measures.

Enable `with_float_reassociation()` for floating-point sums and averages only if the host allows additions to be regrouped. Otherwise request `ordered: true` and merge partials in batch and row order ([Describing a query](../reference/host-api.md#describing-a-query)).

Adaptive grouping can bypass local reduction ([Aggregates](../internals/aggregates.md)), emitting duplicate keys across workers, across batches, and within one batch, so the final merge must never assume unique keys per batch.

### UNNEST

Put safe parent-only predicates in `filter`, single-list element predicates in `element_filter`, and mixed or padded-row predicates in `post_filter`. Match the host's null and empty-list policy (`Drop`, `PreserveNulls`, `PreserveNullsAndEmpty`). ScanDAL tracks whether each list was null, empty, or nonempty, and `element_filter` tests synthetic nulls too, so filtering every element from `[7]` emits no row even under `PreserveNullsAndEmpty`. Side-by-side lists are null-padded, so their element predicates belong in `post_filter`.

## Rules that clear the way

Look through renaming or reordering projections and remap bindings to physical scan columns so rules match directly above the scan.

When an unsupported scalar parent or aggregate stays in the host, extract its pushable scalar children into a scan projection so `Emit::Project` evaluates them on encoded values.

When a residual `WHERE` filter repeats a deterministic `SELECT` expression, move that projection below the filter so `Emit::Project` computes it once, provided every branch evaluates it, all filter inputs stay in the output, and no error guard is bypassed.

Where the host permits short-circuit evaluation, split non-throwing guards out of a throwing residual `FILTER` into a lower `FILTER`. Where both conjuncts must run eagerly, retain the original input until fallible expressions run, for example by emitting a Boolean mask.

For a `LEFT JOIN` with only the ordinary equality `a.k = b.k`, grouping only by `a.k` and counting one right column `COUNT(b.c)` without `DISTINCT` or `FILTER`, push a partial grouped count onto the right scan and sum with `COALESCE(..., 0)` above the join while preserving the count's type and overflow semantics:

```text
Before:                                After:
Aggregate(GROUP BY a.k, COUNT(b.c))    Projection(a.k, COALESCE(SUM(t.n), 0))
  LeftJoin(a.k = b.k)                    Aggregate(GROUP BY a.k, SUM(t.n))
    Scan(a)                                LeftJoin(a.k = t.k)
    Scan(b)                                  Scan(a)
                                             Aggregate(GROUP BY b.k, COUNT(b.c) AS n)
                                               Scan(b)
```

Move a `SEMI` join directly above an `INNER JOIN` onto the one scan supplying its unchanged membership column, provided neither join requires order or uniqueness validation and the move preserves key coercions and errors.

Recognize mixed `DISTINCT` aggregates such as `COUNT(DISTINCT x), SUM(y)` together before the host splits them into separate consumers of a shared input. Disable competing deferred row-ID fetches only for zero-offset limits and Top-N whose leading key binds, and restore them on positioned scans when a residual filter declines pushdown (in DuckDB, when both filter conversion paths decline).

## Connecting operators at run time

Hash joins and Top-N publish runtime bounds in `Wanted::Candidates` ([runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running."), [Runtime filters](../internals/runtime-filters.md)). Publish only infallible predicates that admit every row that can still match, and only tighten on later updates. A key set may publish only after the complete build succeeds: publishing key `1` before the next build batch delivers `2` drops probe rows with `2`, and the retained join cannot recover them.

Ordinary equality-key filters travel only in directions that preserve every output row:

| Join | Safe direction for equality keys |
| --- | --- |
| Inner | Both ways |
| Left semi | Both ways |
| Left anti | Left to right only |
| Left outer | Left to right only |
| Right outer | Right to left only |
| Full outer | Neither |

Right semi and anti joins mirror the left rules. Trace outer-join outputs only through unchanged columns of the preserved side, and keep nulls whenever they affect the result.

Follow unchanged keys through infallible row-local operations and plain-key groupings to every eligible scan. Stop at slices, changed keys, validation checks, or any operation whose errors pruning could suppress, such as a checked cast or a grouped sum that can overflow.

Never publish one branch's filtered subset as the keys of a shared build scan, because another branch may need keys it dropped. Likewise, a shared probe may consume only filters valid at every occurrence. Otherwise give each branch its own scan binding.

Late advice still prunes whatever remains of a running scan, so probe deferral is an improvement rather than a requirement. Where a host opens both join children eagerly, return a lazy stream from a multi-partition probe's coalescer or merge so child streams open on first poll, while keeping every join partition's completion reports intact. Without streaming dynamic filters, a host can materialize a semi-join build once, publish conservative bounds, and reuse the retained keys for the join. Polars supports both that rewrite and streaming integer-key publication.

## Fetching rows by position

Replace a position join with `Gather` ([Random access](../internals/positions.md)) only for a single inner equality between a `UInt64` address column and the unique virtual position of an unrestricted payload scan, declining extra predicates or payload filters, limits, samples, or expansions unless preserved. `Gather` keeps duplicate addresses and shares decoded pages across batches. Drop null addresses, and use `Delivery::missing()` to remove the corresponding input rows for deleted, absent, or out-of-range positions before pairing inputs with payloads.

Lower an explicit row-index gather directly only where visible indices equal physical positions, such as an unfiltered dense prefix. Otherwise translate the indices or keep the host operation with its bounds and null semantics.

Our rules recognize a position join that the query already contains. Splitting a wide scan into a scan of the keys and a later fetch of the payload is a plan choice for the host's optimizer. Either way, pin the complete, unpruned snapshot revision.

## Order of the rules

Filters settle before anything reduces their output, because a limit, Top-N, or aggregate needs its exact input. DataFusion resolves static predicates in `FilterPushdown(Pre)` and attaches dynamic filters in `FilterPushdown(Post)`, then runs `scandal_aggregate_pushdown` while keeping applicable join subscriptions, followed by `scandal_group_topn` on the rewritten aggregate. DuckDB pushes aggregates, Top-N, and `LIMIT` in its post-optimization pass.

Rules whose shapes the host's own passes would hide run before them, since those passes split CTEs, insert exchanges, or add row-ID fetches. DuckDB captures mixed `DISTINCT` aggregates pre-optimization, and DataFusion runs `scandal_position_join` first.

Plain Top-N precedes dynamic filter attachment because a runtime filter on the scan blocks it. DataFusion runs `scandal_unnest_pushdown` before sort pushdown and `FilterPushdown(Post)`, remapping existing parent-column subscriptions and declining an intervening dynamic `FilterExec` whose recheck would disappear. DuckDB runs both in logical optimization before execution-time hash-join filters attach.

See [`vortex_duckdb.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/vortex_duckdb.cpp) and [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) for the full pass sequences.

## Our adapters as templates

Each cell links to the [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") source, `Engine` marks native host support, and a blank cell means that adapter omits the rule. Polars splits coverage across scan hooks, automatic collection rewrites, and opt-in collection rewrites. DataFusion's computed-projection rule still weighs the width of the output ([`project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/project.rs)).

| Rule | DataFusion | DuckDB | Polars |
| --- | --- | --- | --- |
| Filters | [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs), [`filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/filter.rs) | [`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp), [`filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_function/filter.rs) | [`__init__.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/__init__.py), [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Column and nested-field pruning | [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs), [`nested.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/nested.rs) | [`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp), [`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs), [`_joins.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py) (columns only) |
| Computed projections | [`project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/project.rs) | [`project.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| `LIMIT` and `OFFSET` | [`reduce.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/reduce.rs), [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`limit.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/limit.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py), [`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| Top-N | [`topk.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/topk.rs) | [`topk.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| Ungrouped aggregates | [`aggregate/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/aggregate/mod.rs) | [`grouped_aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp), [`aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/aggregate.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| Grouped aggregates and `DISTINCT` | [`aggregate/grouped.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/aggregate/grouped.rs) | [`grouped_aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp), [`distinct.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/distinct.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) (grouped only) |
| Grouped Top-N | [`topk.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/topk.rs) | [`topk.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| `UNNEST` / `explode` | [`unnest/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/unnest/mod.rs) | [`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| Inline renaming projections | [`lowering.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/aggregate/lowering.rs), [`topk.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/topk.rs) | [`project.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp), [`binding_remap.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/binding_remap.cpp) | [`_joins.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py) (join-key aliases), [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) (simple projections and grouped sort aliases) |
| Reuse computed output in residual filter | [`reuse.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/reuse.rs) | [`reuse.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/reuse.cpp) | |
| Computed inputs of retained aggregate | [`projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/projection.rs) | [`project.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp) (list reductions) | |
| Split throwing residual filter guards | | [`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp) | |
| Pre-aggregate left-join counts | [`join_counts.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/join_counts.rs) | | |
| Push semi-join below inner join | | | [`_frame.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_frame.py) |
| Capture mixed `DISTINCT` before CTE split | | [`grouped_aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp) | |
| Disable competing row-ID re-fetch | | [`limit.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/limit.cpp), [`topk.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp) | |
| Publish and propagate join filters | Engine ([`filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/filter.rs)) | Engine, [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) (native table scans), [`multi_file_reader.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/multi_file_reader.cpp) (exported chunks) | [`_joins.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py), [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) |
| Defer eager probe opening | [`probe.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/probe.rs) | Engine | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) (materialized semi-join bounds) |
| Position join / `Gather` | [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs) | [`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp) | [`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py) (`.gather`) |
| Filtered row and distinct estimates | [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs) | [`statistics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/statistics.rs) | |

## Checking that a rule works

Check the optimized plan or intercept the request at scan binding, since hosts such as Polars apply some rewrites after `EXPLAIN`. Compare results and errors with the rule on and off across skewed selectivities and error-prone inputs, then compare `Scan::stats()` counters (`zones_*`, `pages_decoded`, `rows_delivered`, `reads`, `bytes_read`) on the same input ([Test an integration](testing.md)).

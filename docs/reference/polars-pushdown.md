# Polars pushdown reference

Every `scandal.scan_*` frame accepts Polars' filter, projection, and limit hooks and runs automatic rewrites during `.join()` and `.collect()`. Opt into the remaining rewrites with `scandal.collect(...)`, `scandal.StreamingEngine()`, or `scandal.InMemoryEngine()`, directly or via `pl.Config(engine_affinity=...)` ([ScanDAL in Polars](../engines/polars.md)). When a condition fails, Polars runs the operator itself unless a section notes a partial fallback.

| Query shape | What the scan does | Section |
| --- | --- | --- |
| `.filter(...)` | Prunes and filters `&` conditions | [Filters](#filters) |
| `.select("a", "b")` | Reads only requested columns | [Column pruning](#column-pruning) |
| `.select(pl.len())` | Reads zero physical columns | [Column pruning](#column-pruning) |
| `.filter(...).select(...)` | Omits filter-only columns | [Column pruning](#column-pruning) |
| `.select(expr, ...)`, `.with_columns(...)` | Evaluates expressions in the scan | [Computed projections](#computed-projections) |
| `.head(n)`, `.slice(offset, length)` | Jumps to a range or stops early | [Limits and slices](#limits-and-slices) |
| `.gather(idx)`, `.select(pl.col("a").gather(idx))` | Fetches requested row positions | [Row-position gathers](#row-position-gathers) |
| `.explode("items")` | Expands one list column | [List explode](#list-explode) |
| Sliced sort, `top_k`, `bottom_k` | Prunes outside the Top-N cutoff | [Top-N](#top-n) |
| `.select(agg, ...)`, `.group_by(...).agg(...)` | Computes partial aggregates | [Scalar and grouped aggregates](#scalar-and-grouped-aggregates) |
| Joins on integer keys | Shares integer key filters | [Join key pruning](#join-key-pruning) |
| `.join(..., how="semi")` | Builds min/max bounds for the probe | [Semi-join build bounds](#semi-join-build-bounds) |
| Inner join then non-key `semi` join | Moves `semi` below `inner` | [Semi-join push-through](#semi-join-push-through) |

## Filters

Polars pushes row-local filters into the scan as `SELECTION:`. ScanDAL splits top-level `&` [conditions](glossary.md#condition "One of the parts of a filter that are joined by AND.") to prune files, row groups, and pages from metadata [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") before testing surviving rows ([The evidence lattice](../internals/evidence.md)).

For an unsorted five-column `orders` scan (`day`, `status`, `customer`, `amount`, `note`):

```python
orders.filter(
    (pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded")
).select("customer", "amount").explain()
```

The scan node excerpt in `.explain()`, omitting the `simple π` node above it, prints:

```text
PYTHON[ScanDAL] SCAN []
PROJECT 4/6 COLUMNS
SELECTION: (col("day") == 2026-03-14) & (col("status") == "refunded")
INFO: parquet
```

`SELECTION:` confirms only that Polars handed the predicate to ScanDAL. Expressions Polars cannot push stay above the scan in a `FILTER` node.

Conditions:
- The filter must be row-separable, with no window functions (`.over(...)`) or reductions (`.mean()`).
- Each `&` condition must use only columns, the literals below, and the operators below.
- Supported literals are `String`, `Boolean`, signed or unsigned integers up to 64 bits, `Float32`, `Float64`, `Date`, `Datetime` (`ms`, `us`, `ns`), and `Decimal` up to precision 38.
- Comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`) must compare compatible types. Exact decimal comparisons against integer or decimal literals also accept non-overflowing decimal widening casts.
- Boolean tests must be `&`, `|`, `~`, `is_null`, `is_not_null`, `is_nan`, or `is_not_nan`.
- Range checks must use `is_between` with any `closed` mode.
- Membership checks must use `is_in` on a non-list column against a matching-type literal list or single-element imploded `Series`, with either `nulls_equal` setting.
- Arithmetic must be same-type integer or float `+`, `-`, or `*`. Struct access must use `.struct.field("name")`.
- Numeric casts must be infallible value-preserving conversions from `Boolean`, integers up to 64 bits, or floats to a numeric target (`Int8` through `Int64`, `UInt8` through `UInt64`, `Float32`, or `Float64`).
- String matches must be literal `str.starts_with`, literal `str.ends_with`, or `str.contains` with a literal or valid Rust regex within the default size limit while `POLARS_REGEX_SIZE_LIMIT` is unset.
- Date extraction on `us` or `ns` `Datetime` supports `dt.date()`, which uses the local date for zoned timestamps, and `cast(pl.Date)`, which uses the UTC date. Millisecond `Datetime` stays in Polars.
- Timezone and time-unit operations must use `dt.convert_time_zone`, or same-timezone same-or-coarser `cast(pl.Datetime(...))` or `dt.cast_time_unit`.
- Calendar parts must be `year`, `iso_year`, `quarter`, `month`, `week`, `weekday`, `ordinal_day`, or `day` on `Date` or `Datetime`, plus `hour`, `minute`, `second`, `millisecond`, `microsecond`, or `nanosecond` on `Datetime`.
- Under per-file schema alignment (`PYTHON SCAN []`), `n_rows` must be unset and every referenced column must exist physically in the file rather than coming from Hive partitions, `include_file_paths`, or inserted nulls.

When some `&` conditions in a row-separable filter are unsupported, supported siblings still run in ScanDAL. If an unpushed condition can raise an error, Polars may need to evaluate it on every row before discarding any. ScanDAL then keeps rejected rows until Polars runs that condition. Non-row-separable filters are not split on `&`, and Polars evaluates them over the concatenated output.

This filter vocabulary is broader than [rewrite expressions](#rewrite-expressions). A supported filter such as `str.contains` still filters inside a plain scan, but blocks collection rewrites such as Top-N.

Set `POLARS_REGEX_SIZE_LIMIT` to keep `str.contains` in Polars for both regex and `literal=True` calls. Pass `optimizations=pl.QueryOptFlags(predicate_pushdown=False)` to disable Polars predicate pushdown for a collection.

## Column pruning

Polars omits unreferenced columns from the scan request, and ScanDAL prepends a private null column so `select(pl.len())` reads zero physical columns. Directly above a filtered scan, a plain column selection (`simple π`) can also omit filter-only columns from decoding ([Decoding](../internals/decoding.md)).

For an unsorted five-column `orders` scan (`day`, `status`, `customer`, `amount`, `note`):

```python
orders.select(pl.len()).explain()
```

The scan node excerpt in `.explain()` prints:

```text
PYTHON[ScanDAL] SCAN []
PROJECT 1/6 COLUMNS
INFO: parquet
```

The denominator `6` counts the five data columns plus ScanDAL's private null column, so `PROJECT 1/6 COLUMNS` reads zero physical columns. When `simple π` sits directly above a filtered `PYTHON[ScanDAL] SCAN []`, filter-only column omission may run during `.collect()`. When it runs, ScanDAL skips decoding filter-only columns and hands Polars null placeholders for those fields, which `simple π` drops. The `.explain()` plan cannot confirm whether omission will run.

Conditions for filter-only column omission:
- A plain column selection (`simple π`) must sit directly above a single-use `PYTHON[ScanDAL] SCAN []` node with a pushed `SELECTION:`.
- Every condition in `SELECTION:` must bind in ScanDAL, because any remaining filter term for Polars blocks omission.
- The scan must have no pre-filter `n_rows` cap and must not use per-file schema alignment (`PYTHON SCAN []`).
- The query must remain a ScanDAL lazy frame without `.as_polars()` and run with Polars visitor version `(16, 2)`.
- Collection must run synchronously on `auto`, `streaming`, `in-memory`, `scandal.StreamingEngine()`, or `scandal.InMemoryEngine()`, with no `post_opt_callback`.
- Every input in the plan must be a ScanDAL scan combined only with standard lazy operators, with no opaque Python callbacks or `DataFrame` inputs.

Switch off filter-only column omission by calling `.as_polars()` before `.collect()`. Switch off Polars column pruning by passing `optimizations=pl.QueryOptFlags(projection_pushdown=False)`.

## Computed projections

Under ScanDAL's opt-in collection engines, ScanDAL evaluates `.select(...)` and `.with_columns(...)` expressions inside the scan and exports only the output columns ([Staying encoded](../internals/encoded.md)).

```python
scandal.collect(
    orders.select("customer", (pl.col("amount") * 2).alias("doubled")),
    engine="streaming",
)
```

This rewrite runs during collection, so `.explain()` still prints Polars' projection node above `PYTHON[ScanDAL] SCAN []`.

Conditions:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap on the scan.
- Every projection expression and any pushed filter on the scan must use only [rewrite expressions](#rewrite-expressions).
- A `.select(...)` must reference at least one column across its expressions, because a literal-only `.select(...)` emits one row even on an empty table.
- The bound output schema must match Polars' expected output schema exactly.

Switch this rewrite off by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`. Plain `q.collect()` still selects ScanDAL when `pl.Config(engine_affinity=...)` is set to a ScanDAL engine.

## Limits and slices

Polars can pass an unfiltered `.head(n)` or `.slice(0, n)` directly into the scan when `slice_pushdown` is enabled. Under ScanDAL's opt-in collection engines, an eligible unfiltered file `.slice(offset, length)` jumps directly to the requested row range ([Random access](../internals/positions.md)). Otherwise, a non-negative `.slice(offset, length)` or filtered `.head(n)` requests a prefix of `offset + length` surviving rows if its filter binds.

For an unsorted five-column `orders` scan (`day`, `status`, `customer`, `amount`, `note`):

```python
orders.head(20).explain()
```

```text
PYTHON[ScanDAL] SCAN []
PROJECT 5/6 COLUMNS
SLICE: Positive { offset: 0, len: 20 }
INFO: parquet
```

Filtered `.head(n)` and non-zero-offset `.slice(offset, length)` rewrite during collection, so `.explain()` still prints Polars' slice node above `PYTHON[ScanDAL] SCAN []`.

Conditions for `.slice(offset, length)` and filtered `.head(n)`:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap or [join key pruning](#join-key-pruning) link on the scan.
- Any pushed filter on the scan must use only [rewrite expressions](#rewrite-expressions).
- Direct row-range jumping requires an unfiltered file scan, not Iceberg, Delta, or Lance tables. The scan must know its total row count with no row-address gaps or deleted rows.
- Negative offsets require direct row-range jumping with `abs(offset)` at most the total row count.

When direct jumping cannot apply and `offset >= 0`, ScanDAL stops after `offset + length` surviving rows and Polars slices that prefix. Negative offsets have no prefix fallback and stay in Polars. When Polars passes a pre-filter `n_rows` cap together with a filter on a table format or past a file scan's known dense prefix, ScanDAL counts the visible prefix before discarding filtered rows.

Switch off `.slice(offset, length)` and filtered `.head(n)` rewrites by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`. Switch off Polars' unfiltered `SLICE:` pushdown by passing `optimizations=pl.QueryOptFlags(slice_pushdown=False)`.

## Row-position gathers

Under ScanDAL's opt-in collection engines, ScanDAL replaces `.gather(...)` and expression-level `.select(pl.col(...).gather(...))` with random-access reads that select only the requested row positions ([Random access](../internals/positions.md)). The result preserves the requested order and duplicate positions, while physical reads may still bridge small gaps between nearby spans.

```python
scandal.collect(orders.gather([42, 7, 42]), engine="streaming")
```

This rewrite runs during collection, so `.explain()` still prints Polars' gather or projection node above `PYTHON[ScanDAL] SCAN []`.

Conditions:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap on the scan.
- The scan must be an unfiltered file scan, not Iceberg, Delta, or Lance tables.
- For frame-level `.gather(idx)`, `idx` must be an integer literal, an integer list literal, or `idx.lazy()` for an unfiltered single-column integer `DataFrame`.
- For expression-level `.select(pl.col("a").gather(idx), ...)`, every expression must be a non-scalar `.gather(...)`, not `.get(...)`, of a distinct plain column using the exact same integer literal or integer list literal.
- For positive indices, ScanDAL must know the row positions through the largest index, even when `null_on_oob=True`.
- Negative indices require a known total row count with no gaps or deletions, and `abs(idx)` must not exceed that count.

Switch this rewrite off by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`.

## List explode

Under ScanDAL's opt-in collection engines, ScanDAL expands a single list column inside the scan and emits expanded rows directly to Polars ([Lists and UNNEST](../internals/lists.md)).

For a scan `orders_with_items` containing a `customer` column and a list column `items`:

```python
scandal.collect(
    orders_with_items.select("customer", "items").explode("items"),
    engine="streaming",
)
```

This rewrite runs during collection, so `.explain()` still prints Polars' explode node above `PYTHON[ScanDAL] SCAN []`.

Conditions:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap on the scan.
- The `.explode(col)` call must name a single list or fixed-size list column.
- `empty_as_null=True` with `keep_nulls=False` stays in Polars. The other three flag combinations push down.
- Any pushed filter on the scan must use only [rewrite expressions](#rewrite-expressions).

Switch this rewrite off by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`.

## Top-N

ScanDAL pushes the Top-N cutoff of `.sort(...).head(n)`, `.sort(...).slice(offset, n)`, `.top_k(...)`, and `.bottom_k(...)` into the scan on both ordinary `.collect()` and ScanDAL engines ([Runtime filters](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)). ScanDAL prunes files, row groups, and pages outside the cutoff while Polars runs the final sort and slice. Above an eligible unordered `.group_by(...).agg(...)`, ScanDAL can also push leading grouping column names as a grouped Top-N cutoff together with partial aggregation.

```python
orders.filter(pl.col("amount") > 0).sort("amount", descending=True).head(20).explain()
```

```text
SORT BY [slice: (0, 20), ...]
  PYTHON[ScanDAL] SCAN []
  ...
```

Polars 2.2 fuses the slice into `SORT BY [slice: (0, 20), ...]`. Because the rewrite runs during collection, this line shows only that the plan shape is eligible. A query such as `orders.head(30).sort("id").head(7)` does not rewrite because `head(30)` puts a row cap on the scan first.

Conditions:
- The query must satisfy the scan placement and visitor version `(16, 2)` requirements in [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap on the scan.
- On ordinary `.collect(...)` (`auto`, `streaming`, or `in-memory`), the frame must remain a ScanDAL lazy frame without `.as_polars()` and contain no joins.
- On ordinary `.collect(...)`, only standard scan-chain methods may sit between the scan and collection (`filter`, `select`, `sort`, `top_k`, `bottom_k`, `slice`, `head`, `with_columns`, `rename`, `set_sorted`, `cache`, or `group_by`).
- Under opt-in ScanDAL engines, plain Top-N skips scans already wired by [join key pruning](#join-key-pruning), and `scandal.InMemoryEngine()` can also rewrite a Top-N subtree inside a larger plan.
- The slice offset must be non-negative, and `.head(...)` or `.slice(...)` must sit above `.sort(...)` rather than below it.
- The sort must sit directly above the scan or directly above an eligible unordered `.group_by(...).agg(...)`, with no intervening filter or projection on the aggregate output.
- Optional plain column selections may sit above the sort. Under opt-in ScanDAL engines, `set_sorted` may also sit above it.
- Every sort key must use only [rewrite expressions](#rewrite-expressions), reference at least one column, be infallible, and produce a comparable non-nested type (primitive, boolean, string, binary, decimal, date, or timestamp).
- Any pushed filter on the scan must use only [rewrite expressions](#rewrite-expressions). A filter such as `str.contains` pushes down normally as a filter, but blocks Top-N.
- For grouped Top-N, every sort key must be a plain output column name from an eligible `.group_by(...).agg(...)` under [Scalar and grouped aggregates](#scalar-and-grouped-aggregates). At least the leading sort key must be a grouping key for a cutoff to push.

When a sliced sort over an eligible `.group_by(...).agg(...)` uses only plain output column names but leads with an aggregate measure instead of a grouping key, no Top-N cutoff is pushed, yet partial aggregation still runs inside ScanDAL even on ordinary `.collect()`.

Switch off automatic Top-N by calling `q.as_polars().collect(engine="streaming")` or `q.as_polars().collect(engine="in-memory")`. Under `scandal.collect`, `scandal.StreamingEngine()`, or `scandal.InMemoryEngine()`, Top-N runs whenever the conditions hold.

## Scalar and grouped aggregates

Under ScanDAL's opt-in collection engines, ScanDAL computes partial aggregate states inside the scan and emits those partial results for Polars to merge ([Aggregates](../internals/aggregates.md)). Metadata statistics can answer whole files or row groups without reading data pages.

```python
scandal.collect(
    orders.group_by("customer").agg(
        pl.len().alias("n"),
        pl.col("amount").filter(pl.col("status") == "refunded").max().alias("max_refund"),
    ),
    engine="streaming",
)
```

This rewrite runs during collection, so `.explain()` still prints Polars' aggregate node above `PYTHON[ScanDAL] SCAN []`.

Conditions:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap on the scan.
- Grouped aggregates, not scalar `.select(...)` aggregates, also push on ordinary `.collect(...)` directly beneath a sliced column-name sort as in [Top-N](#top-n).
- A scalar `.select(...)` must contain only aggregate expressions or `pl.len()`.
- A `group_by` must be unordered (`maintain_order=False`), with no `group_by_dynamic`, `rolling`, slice, or `map_groups`/`apply`. Every grouping key must be non-nested and reference at least one column.
- Supported reductions are `pl.len()`, `count()`, integer `sum()` on signed or unsigned integers up to 64 bits, and non-nested `min()` or `max()`. Float `sum()`, decimal `sum()`, and `mean()` stay in Polars.
- Filtering a reduction's input expression is supported with `.filter(cond)` or `pl.when(cond).then(expr)` with a null default. Filtering the aggregate result after `.agg(...)` does not push down.
- Conditional row counts are supported as `pl.col("x").filter(cond).len()`.
- Conditional integer sums also accept `pl.when(cond).then(expr).otherwise(0)` with a literal integer `0` default.
- Every reduction other than `pl.len()` must reference at least one column, so constant-only measures such as `pl.lit(1).sum()` stay in Polars.
- Every grouping key, measure input, condition, and pushed scan filter must use only [rewrite expressions](#rewrite-expressions).

Switch this rewrite off by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`. For a sliced column-name sort over `group_by`, also call `.as_polars()` first.

## Join key pruning

On both ordinary `.collect()` and ScanDAL engines, ScanDAL traces unchanged integer join keys between ScanDAL scans. When a scan finishes without error, it publishes its observed key set or range as a [runtime filter](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") to prune the other scan without blocking it ([Runtime filters](../internals/runtime-filters.md)).

Key transfer follows the join direction:
- `inner` (with optional row-local fused predicate) and `semi`: both scans can prune each other.
- `left` and `anti`: the left scan can prune the right scan.
- `right`: the right scan can prune the left scan.
- Across outer joins, only the preserved side carries keys onward to later joins.

```python
orders.join(
    customers.filter(pl.col("region") == "EU"),
    left_on="customer",
    right_on="cust_id",
).collect()
```

Key links attach during collection, so `.explain()` still prints Polars' join node over `PYTHON[ScanDAL] SCAN []` inputs.

Conditions:
- The query must remain a ScanDAL lazy frame without `.as_polars()` and run with Polars visitor version `(16, 2)`.
- Collection must run synchronously on `auto`, `streaming`, `in-memory`, `scandal.StreamingEngine()`, or `scandal.InMemoryEngine()`, with no `post_opt_callback`.
- Every leaf input in the plan must be a `PYTHON[ScanDAL] SCAN []` with no pre-filter `n_rows` cap.
- Every join in the plan must use `validate="m:m"`.
- Unsupported operators or callbacks anywhere in the plan disable key transfer (such as `DataFrame` inputs, `pl.concat`, `with_row_index`, `explode`, `gather`, window expressions, `join_asof`, `join_where`, or Python callbacks).
- Join keys must be unchanged, matching-type signed or unsigned integers up to 64 bits, excluding `Int128` and `UInt128`, from two distinct scan occurrences.
- A scan publishes or consumes join keys only when all of its pushed filter conditions bind in ScanDAL with no residual filter.
- Between a scan and a join, keys trace through plain key references, renames, row-local filters, `.cache()`, `.set_sorted(...)`, unsliced local sorts, and plain column-key `.group_by(...)` with simple reductions (`pl.len()`, `count()`, `n_unique()`, `min()`, `max()`, or non-decimal `sum()`).

Tracing stops on a branch at the first transformation that breaks the key link, such as `with_columns`, `.slice(...)`, a computed expression, a `full` or `cross` join, or a sliced join. A `full`, `cross`, or sliced join visits both children first, so joins below it can still transfer keys.

Self-joining the same lazy frame variable (`orders.join(orders, ...)`) shares one scan occurrence and transfers no keys. Open two `scandal.scan_*` bindings instead. Reusing a bare scan variable in separate bare joins creates independent scan occurrences that can publish keys, whereas reusing a derived subplan shares its scan occurrence. A shared scan occurrence never publishes keys and consumes a runtime filter only when that filter applies to every occurrence.

Switch this rewrite off by calling `.as_polars()` before `.collect()`.

## Semi-join build bounds

Under ScanDAL's opt-in collection engines, ScanDAL materializes all right-hand build keys of a `semi` join in memory first and retains them for Polars to run the join, even under `engine="streaming"`. From those keys it attaches min/max pruning bounds to the left scan before Polars executes the semi-join ([Runtime filters](../internals/runtime-filters.md)). This enables pruning on string, float, and integer keys, including when the build side is an in-memory `DataFrame`.

```python
scandal.collect(
    orders.join(refunded_ids.lazy(), left_on="customer", right_on="id", how="semi"),
    engine="streaming",
)
```

This rewrite runs during collection, so `.explain()` still prints Polars' semi-join node above `PYTHON[ScanDAL] SCAN []`.

Conditions:
- The query must use an opt-in ScanDAL engine under [collection rewrite rules](#collection-rewrite-rules), with no pushed row cap or existing [join key pruning](#join-key-pruning) link on either participating scan.
- The join must be an unsliced `how="semi"` join with no extra predicate and `maintain_order` set to `"none"` or `"left"`.
- Join keys must be plain column names with matching types on both sides and no repeated column names on the right.
- Key types must be integers up to 64 bits, floats, or `String`.
- The left input must be a `PYTHON[ScanDAL] SCAN []` scan, and the right input must be either an unfiltered `DataFrame` scan (`df.lazy()`) or a `PYTHON[ScanDAL] SCAN []` scan.
- On a two-scan semi-join over integer keys up to 64 bits, [join key pruning](#join-key-pruning) wires the scans first and prevents this rewrite.
- Any pushed filter on a participating ScanDAL scan must use only [rewrite expressions](#rewrite-expressions).

Switch this rewrite off by running `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`.

## Semi-join push-through

When a `semi` join on a non-key column directly follows an `inner` join of two bare ScanDAL scans, `.join(...)` moves the `semi` join below the `inner` join onto the scan that supplies that column. Because this rewrite happens while building the lazy frame, it does not depend on collection passes or visitor version `(16, 2)`. Filtering that input before the inner join reduces the rows entering the inner join. Because the moved `semi` join is now a subtree below `INNER JOIN`, streaming collection cannot replace it with [semi-join build bounds](#semi-join-build-bounds). Only `scandal.InMemoryEngine()` can rewrite subtrees.

Here `orders` owns `customer` and `customers` owns `cust_id` and `region`:

```python
orders.join(customers, left_on="customer", right_on="cust_id").join(
    eu_regions, left_on="region", right_on="r", how="semi"
).explain()
```

```text
INNER JOIN:
LEFT PLAN ON: [col("customer")]
  PYTHON[ScanDAL] SCAN []
  ...
RIGHT PLAN ON: [col("cust_id")]
  SEMI JOIN:
  LEFT PLAN ON: [col("region")]
    PYTHON[ScanDAL] SCAN []
    ...
  RIGHT PLAN ON: [col("r")]
    ...
  END SEMI JOIN
END INNER JOIN
```

Conditions:
- Both inputs to the inner join must be bare `PYTHON[ScanDAL] SCAN []` lazy frames, with no `.filter(...)`, `.select(...)`, `.as_polars()`, or per-file schema alignment applied before the inner join.
- The two inner-join scans must have disjoint column names, and the inner join key columns must have the same data type.
- Both joins must use a single plain string column name on each side, not a list, wildcard, `^` regex, or expression.
- Both joins must use `validate="m:m"` and `maintain_order` set to `None` or `"none"`.
- The `semi` join must directly follow the inner join and match on a non-key column owned by one of the two inner-join scans.

Switch this rewrite off by calling `.as_polars()` on either scan or on the inner join result before calling `.join(...)`. Calling `.as_polars()` after the `semi` join cannot undo the move.

## Collection rewrite rules

Collection-time passes inspect Polars' optimized IR during collection and require Polars visitor version `(16, 2)`, `background=False`, and no `post_opt_callback`. The `.join()` move in [Semi-join push-through](#semi-join-push-through) happens when building the lazy frame and is not gated by these checks.

Opt-in collection rewrites require one of these modes, passed directly or via `pl.Config(engine_affinity=...)`:
- `scandal.collect(q, engine="streaming")`, `scandal.collect(q, engine="auto")`, or `scandal.StreamingEngine()`: the rewritten operator must sit at the query root. Plain column selections, `set_sorted`, or a `sort` on [rewrite expressions](#rewrite-expressions) may sit above it.
- `scandal.collect(q, engine="in-memory")` or `scandal.InMemoryEngine()`: the rewritten operator may sit as a subtree inside a larger non-eager plan, which Polars materializes in memory.

Common scan requirements for opt-in rewrites and Top-N:
- The rewritten operator must sit directly above a `PYTHON[ScanDAL] SCAN []` node, with optional plain column selections or `hint.sorted(...)` in between.
- Per-file schema alignment (`PYTHON SCAN []`) disables collection rewrites.
- A scan already carrying a pushed row cap (`SLICE:` or `n_rows`) blocks these replacements.

### Rewrite expressions

Collection-time rewrites accept a smaller expression set than [Filters](#filters):
- Columns, `String` and `Boolean` literals, signed or unsigned integer literals up to 64 bits (including `Int32` and `UInt8`), and finite `Float32` or `Float64` literals.
- Same-type integer or float `+`, `-`, and `*`.
- Comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`), `&`, `|`, `~`, `is_null`, `is_not_null`, `is_nan`, and `is_not_nan`.

Any pushed filter on a scan rewritten at collection time must also stay within this set. A filter using broader [Filters](#filters) features, such as `str.contains`, still filters inside a plain scan but blocks collection rewrites such as Top-N.

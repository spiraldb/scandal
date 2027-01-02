# Polars pushdown reference

Every `scandal.scan_*` frame accepts Polars' scan hooks and runs automatic rewrites during `.join()` and `.collect()`. Opt into the remaining rewrites with `scandal.collect(...)`, `scandal.StreamingEngine()`, or `scandal.InMemoryEngine()`, directly or via `pl.Config(engine_affinity=...)` ([ScanDAL in Polars](../engines/polars.md)). When a condition fails, Polars runs the operator itself unless a section notes a partial fallback. [Optimizer rules](../extend/optimizer-rules.md) explains what these rewrites have in common across engines.

| Query shape | What the scan does | Section |
| --- | --- | --- |
| `.filter(...)` | Prunes and filters `&` conditions | [Filters](#filters) |
| `.select("a", "b")` | Decodes only requested columns | [Column pruning](#column-pruning) |
| `.select(pl.len())` | Decodes zero physical columns | [Column pruning](#column-pruning) |
| `.filter(...).select(...)` | Omits filter-only columns from output | [Column pruning](#column-pruning) |
| `.select(expr, ...)`, `.with_columns(...)` | Evaluates expressions in the scan | [Computed projections](#computed-projections) |
| `.head(n)`, `.slice(offset, length)` | Jumps to a range or stops early | [Limits and slices](#limits-and-slices) |
| `.gather(idx)`, `.select(pl.col("a").gather(idx))` | Fetches requested row positions | [Row-position gathers](#row-position-gathers) |
| `.explode("items")` | Expands one list column | [List explode](#list-explode) |
| Sliced sort, `top_k`, `bottom_k` | Prunes outside the Top-N cutoff | [Top-N](#top-n) |
| `.select(agg, ...)`, `.group_by(...).agg(...)` | Computes partial aggregates | [Scalar and grouped aggregates](#scalar-and-grouped-aggregates) |
| Joins on integer keys | Shares integer key filters | [Join key pruning](#join-key-pruning) |
| `.join(..., how="semi")` | Builds min/max bounds for the probe | [Semi-join build bounds](#semi-join-build-bounds) |
| Inner join then non-key `semi` join | Moves `semi` below `inner` | [Semi-join push-through](#semi-join-push-through) |

## Collection rewrite rules

Pushdowns run in four phases with different activation and fallback rules:

| Phase | Operators | Requirements | How to switch off |
| --- | --- | --- | --- |
| Polars scan hooks | Filters, column pruning, unfiltered `.head(n)` / `.slice(0, n)` | Any Polars engine and `PYTHON[ScanDAL] SCAN []` (partial filters under `PYTHON SCAN []`) | `pl.QueryOptFlags(predicate_pushdown=False)`, `projection_pushdown=False`, or `slice_pushdown=False` |
| Lazy-frame construction | Semi-join push-through | Runs inside `.join()` on bare ScanDAL frames and ignores visitor version and collection flags | Call `.as_polars()` on either input or the inner join before `.join(...)` |
| Automatic collection | Filter-only column omission, Top-N, grouped aggregates under a sliced column-name sort, join key pruning | ScanDAL frame without `.as_polars()`, visitor `(16, 2)`, `background=False`, no `post_opt_callback`, local Polars or ScanDAL engine | Call `.as_polars()` before `.collect()` |
| Opt-in collection | Computed projections, filtered `.head`/general `.slice`, `gather`, `explode`, standalone aggregates, semi-join build bounds, Top-N subtrees | `scandal.collect(...)`, `StreamingEngine()`, or `InMemoryEngine()`, visitor `(16, 2)`, `background=False`, no `post_opt_callback` | Run `q.collect(engine="streaming")` or `q.collect(engine="in-memory")`, plus `.as_polars()` for sliced column-name sorts over `group_by` |

On any Polars IR visitor version other than `(16, 2)`, automatic and opt-in collection passes turn off silently while Polars scan hooks and lazy-frame `.join()` rewrites still run. Plain `q.collect()` still picks ScanDAL when `pl.Config(engine_affinity=...)` is set to a ScanDAL engine.

Under `scandal.collect(q, engine="streaming")`, `engine="auto"`, or `scandal.StreamingEngine()`, an opt-in rewritten operator must sit at the query root. Plain column selections, `set_sorted`, or a `sort` on [Rewrite expressions](#rewrite-expressions) may sit above it. Under `engine="in-memory"` or `scandal.InMemoryEngine()`, it may also sit as a subtree inside a larger non-eager plan, which Polars materializes in memory.

Common scan requirements for opt-in rewrites and Top-N:

- The operator sits directly above `PYTHON[ScanDAL] SCAN []`, with optional `simple π` or `hint.sorted(...)` in between.
- Per-file schema alignment (`PYTHON SCAN []`) and any pushed row cap (`SLICE:` or `n_rows`) disable collection rewrites.
- Any pushed filter on the scan must stay within [Rewrite expressions](#rewrite-expressions).

### Rewrite expressions

Collection-time rewrites accept a smaller expression set than [Filters](#filters):

- Columns, `String` and `Boolean` literals, signed or unsigned integer literals up to 64 bits, and finite `Float32` or `Float64` literals.
- Same-type integer or float `+`, `-`, and `*`.
- Comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`), `&`, `|`, `~`, `is_null`, `is_not_null`, `is_nan`, and `is_not_nan`.

A broader [Filters](#filters) expression such as `str.contains` still filters a plain scan, but blocks collection rewrites such as Top-N.

## Filters

Polars pushes row-local filters into the scan as `SELECTION:`. ScanDAL splits top-level `&` [conditions](glossary.md#condition "One of the parts of a filter that are joined by AND.") to prune files, row groups, and pages from metadata [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") before testing surviving rows ([The evidence lattice](../internals/evidence.md)).

For an unsorted five-column `orders` scan (`day`, `status`, `customer`, `amount`, `note`):

```python
orders.filter(
    (pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded")
).select("customer", "amount").explain()
```

```text
PYTHON[ScanDAL] SCAN []
PROJECT 4/6 COLUMNS
SELECTION: (col("day") == 2026-03-14) & (col("status") == "refunded")
INFO: parquet
```

`SELECTION:` confirms only that Polars offered the predicate to ScanDAL. Expressions Polars cannot push stay above the scan in `FILTER`.

- The filter must be row-separable, with no window functions (`.over(...)`) or reductions (`.mean()`).
- Supported literals: `String`, `Boolean`, integers up to 64 bits, `Float32`, `Float64`, `Date`, `Datetime` (`ms`, `us`, `ns`), and `Decimal` up to precision 38.
- Comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`) require compatible types, including decimal widening casts against integer or decimal literals. The adapter binds both sides at a common scale. Decimal casts to `Float64` push down for scales 0 through 22, where the power of ten is exact. [ScanDAL compiles the threshold](../internals/evidence.md#why-in-asks-for-more-proof) in the stored decimal type.
- Boolean and range tests: `&`, `|`, `~`, `is_null`, `is_not_null`, `is_nan`, `is_not_nan`, and `is_between` in any `closed` mode.
- Membership tests: `is_in` on a non-list column against a matching-type literal list or single-element imploded `Series`, with either `nulls_equal` setting.
- Arithmetic and structs: same-type integer or float `+`, `-`, `*`, and `.struct.field("name")`.
- Numeric casts: infallible value-preserving conversions from `Boolean`, integers up to 64 bits, or floats to `Int8`..`Int64`, `UInt8`..`UInt64`, `Float32`, or `Float64`.
- Strings: literal `str.starts_with`, literal `str.ends_with`, and `str.contains` with a literal or valid Rust regex within the default limit while `POLARS_REGEX_SIZE_LIMIT` is unset. Setting `POLARS_REGEX_SIZE_LIMIT` keeps all `str.contains` calls in Polars.
- Dates and timezones: `dt.date()` for local dates and `cast(pl.Date)` for UTC dates on `us` or `ns` `Datetime` (not `ms`), `dt.convert_time_zone`, and same-timezone same-or-coarser `cast(pl.Datetime(...))` or `dt.cast_time_unit`.
- Calendar parts: `year`, `iso_year`, `quarter`, `month`, `week`, `weekday`, `ordinal_day`, and `day` on `Date` or `Datetime`, plus `hour`, `minute`, `second`, `millisecond`, `microsecond`, and `nanosecond` on `Datetime`.
- Under `PYTHON SCAN []`, `n_rows` must be unset and every referenced column must exist physically in the file rather than coming from Hive partitions, `include_file_paths`, or inserted nulls.

When some `&` conditions in a row-separable filter are unsupported, supported siblings still run in ScanDAL. If an unpushed condition can raise an error, ScanDAL keeps rejected rows masked until Polars evaluates that condition. Non-row-separable filters stay whole in Polars.

## Column pruning

Polars omits unreferenced columns from the scan request so ScanDAL does not decode them, though physical reads can still transfer opening or bridged bytes ([I/O](../internals/io.md)). ScanDAL prepends a private null height column so `orders.select(pl.len())` prints `PROJECT 1/6 COLUMNS` on the five-column `orders` scan and decodes zero physical columns.

When a plain column selection (`simple π`) sits directly above a filtered `PYTHON[ScanDAL] SCAN []` and every `SELECTION:` term binds, ScanDAL omits filter-only columns from output and inserts null placeholders for `simple π` to drop. Undecided rows still evaluate those filter-only columns, decoding their values or codes as needed ([Decoding](../internals/decoding.md)). `.explain()` cannot confirm whether omission runs.

Conditions for filter-only column omission beyond [Automatic collection](#collection-rewrite-rules):

- `simple π` sits directly above a single-use `PYTHON[ScanDAL] SCAN []` with a pushed `SELECTION:` whose conditions all bind in ScanDAL, and no `n_rows` cap.
- Every input in the plan is a ScanDAL scan combined only with standard lazy operators, with no opaque Python callbacks or `DataFrame` inputs.

## Computed projections

Under opt-in collection, ScanDAL evaluates `.select(...)` and `.with_columns(...)` expressions inside the scan and exports only output columns ([Staying encoded](../internals/encoded.md)).

```python
scandal.collect(
    orders.select("customer", (pl.col("amount") * 2).alias("doubled")),
    engine="streaming",
)
```

Conditions beyond [Opt-in collection](#collection-rewrite-rules):

- Every projection expression uses only [Rewrite expressions](#rewrite-expressions).
- `.select(...)` references at least one column, because a literal-only `.select(...)` emits one row even on an empty table.
- The bound output schema matches Polars' expected output schema exactly.

## Limits and slices

Polars passes unfiltered `.head(n)` or `.slice(0, n)` directly into the scan as `SLICE: Positive { offset: 0, len: n }`. Under opt-in collection, an eligible unfiltered file `.slice(offset, length)` jumps directly to the row range ([Random access](../internals/positions.md)). Otherwise, a non-negative `.slice(offset, length)` or filtered `.head(n)` requests a prefix of `offset + length` surviving rows and lets Polars slice that prefix.

```python
orders.head(20).explain()
```

```text
PYTHON[ScanDAL] SCAN []
PROJECT 5/6 COLUMNS
SLICE: Positive { offset: 0, len: 20 }
INFO: parquet
```

Conditions for `.slice(offset, length)` and filtered `.head(n)` beyond [Opt-in collection](#collection-rewrite-rules):

- No active [Join key pruning](#join-key-pruning) link on the scan.
- Direct row-range jumping requires an unfiltered file scan (not Iceberg, Delta, or Lance) with a known total row count and no row-address gaps or deletes.
- Negative offsets require direct row-range jumping with `abs(offset)` at most the total row count. They have no prefix fallback.

When Polars passes a pre-filter `n_rows` cap together with a filter on a table format or past a file scan's known dense prefix, ScanDAL counts the visible prefix before discarding filtered rows.

## Row-position gathers

Under opt-in collection, ScanDAL replaces `.gather(...)` and expression-level `.select(pl.col(...).gather(...))` with random-access reads that preserve requested order and duplicates while physical reads may still bridge small gaps ([Random access](../internals/positions.md)).

```python
scandal.collect(orders.gather([42, 7, 42]), engine="streaming")
```

Conditions beyond [Opt-in collection](#collection-rewrite-rules):

- Must be an unfiltered file scan, not Iceberg, Delta, or Lance.
- Frame-level `.gather(idx)` requires an integer literal, integer list literal, or `idx.lazy()` from an unfiltered single-column integer `DataFrame`.
- Expression-level `.select(pl.col("a").gather(idx), ...)` requires every expression to be a non-scalar `.gather(...)` (not `.get(...)`) of a distinct plain column sharing the exact same integer literal or integer list literal.
- Positive indices require known row positions through the largest index, even when `null_on_oob=True`. Negative indices require a known total row count with no gaps or deletes and `abs(idx)` at most that count.

## List explode

Under opt-in collection, ScanDAL expands one list column inside the scan and emits expanded rows directly ([Lists and UNNEST](../internals/lists.md)).

```python
scandal.collect(
    orders_with_items.select("customer", "items").explode("items"),
    engine="streaming",
)
```

Conditions beyond [Opt-in collection](#collection-rewrite-rules):

- `.explode(col)` names a single list or fixed-size list column. Multi-column `.explode(["a", "b"])` stays in Polars because it must raise an error when the lengths differ.
- `empty_as_null=True` with `keep_nulls=False` stays in Polars. The other three flag combinations push down.

## Top-N

ScanDAL pushes the Top-N cutoff of `.sort(...).head(n)`, `.sort(...).slice(offset, n)`, `.top_k(...)`, and `.bottom_k(...)` on both automatic and opt-in collection ([Runtime filters](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)). Polars runs the final sort and slice. Above an eligible unordered `.group_by(...).agg(...)`, ScanDAL can also push leading grouping column names as a grouped Top-N cutoff together with partial aggregation.

```python
orders.filter(pl.col("amount") > 0).sort("amount", descending=True).head(20).explain()
```

```text
SORT BY [slice: (0, 20), ...]
  PYTHON[ScanDAL] SCAN []
  ...
```

Polars 2.2 fuses the slice into `SORT BY [slice: (0, 20), ...]`, confirming only that the plan shape is eligible. `orders.head(30).sort("id").head(7)` does not rewrite because `head(30)` puts a row cap on the scan first.

Conditions beyond [Collection rewrite rules](#collection-rewrite-rules):

- On ordinary `.collect(...)`, the frame must contain no joins and only standard scan-chain methods (`filter`, `select`, `sort`, `top_k`, `bottom_k`, `slice`, `head`, `with_columns`, `rename`, `set_sorted`, `cache`, `group_by`).
- Plain Top-N skips scans linked by [Join key pruning](#join-key-pruning).
- The slice offset must be non-negative and sit above `.sort(...)`, directly above the scan or an eligible unordered `.group_by(...).agg(...)` with no intervening filter or projection. Plain column selections (and `set_sorted` under opt-in engines) may sit above the sort.
- Every sort key must use [Rewrite expressions](#rewrite-expressions), reference at least one column, be infallible, and produce a comparable non-nested type (primitive, boolean, string, binary, decimal, date, or timestamp).
- For grouped Top-N, every sort key must be a plain output column name from an eligible `.group_by(...).agg(...)` under [Scalar and grouped aggregates](#scalar-and-grouped-aggregates). At least the leading sort key must be a grouping key to push a cutoff.

A sliced sort over an eligible `.group_by(...).agg(...)` can use plain output column names and still lead with an aggregate measure instead of a grouping key. In that case no Top-N cutoff pushes, yet partial aggregation still runs inside ScanDAL even on ordinary `.collect()`.

## Scalar and grouped aggregates

ScanDAL computes mergeable partial aggregate states inside the scan and emits them for Polars to merge ([Aggregates](../internals/aggregates.md)). Metadata statistics can answer whole files or row groups without decoding data pages. Because adaptive bypass can pass through unmerged rows on high-cardinality groups, Polars always performs the final merge.

Standalone scalar and `group_by` aggregates require [Opt-in collection](#collection-rewrite-rules). An eligible unordered `group_by` directly beneath a sliced column-name sort also aggregates on ordinary `.collect()`, even when sorting by a measure (see [Top-N](#top-n)).

```python
scandal.collect(
    orders.group_by("customer").agg(
        pl.len().alias("n"),
        pl.col("amount").filter(pl.col("status") == "refunded").max().alias("max_refund"),
    ),
    engine="streaming",
)
```

Conditions beyond [Collection rewrite rules](#collection-rewrite-rules):

- Scalar `.select(...)` must contain only aggregate expressions or `pl.len()`.
- `group_by` must be unordered (`maintain_order=False`), with no `group_by_dynamic`, `rolling`, slice, or `map_groups`/`apply`. Grouping keys must be non-nested and reference at least one column.
- Supported reductions: `pl.len()`, `count()`, integer `sum()` up to 64 bits, and non-nested `min()` or `max()`. Float `sum()`, decimal `sum()`, and `mean()` stay in Polars.
- Conditional reduction inputs support `.filter(cond)`, `pl.when(cond).then(expr)` with null default, `pl.col("x").filter(cond).len()`, and for integer sums `pl.when(cond).then(expr).otherwise(0)` with literal integer `0`. Post-aggregate filters stay in Polars.
- Every reduction other than `pl.len()` must reference at least one column. Every key, measure input, and condition must use [Rewrite expressions](#rewrite-expressions).

## Join key pruning

Under automatic and opt-in collection, ScanDAL traces unchanged integer join keys between ScanDAL scans. When one scan finishes without error, it publishes its observed key set or range as a [runtime filter](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") to prune the other without blocking it ([Runtime filters](../internals/runtime-filters.md)).

- `inner` (with optional row-local fused predicate) and `semi`: both scans prune each other.
- `left` and `anti`: left prunes right. `right`: right prunes left.
- Across outer joins, only the preserved side carries keys to later joins.

```python
orders.join(
    customers.filter(pl.col("region") == "EU"),
    left_on="customer",
    right_on="cust_id",
).collect()
```

Each `PYTHON[ScanDAL] SCAN []` node in the optimized IR is one **scan occurrence**. Reusing a scan variable across branches determines whether occurrences are independent or shared:

| Pattern using `orders` | Scan occurrences | Publishes keys | Consumes runtime filter |
| --- | --- | --- | --- |
| `orders.join(orders, ...)` (self-join) | One shared | No | No |
| `orders.join(a, ...)` and `orders.join(b, ...)` (separate bare joins) | Two independent | Yes | Yes |
| `f = orders.filter(...); f.join(a, ...)` reused in two branches | One shared | No | Only filters valid at every occurrence |

Open two `scandal.scan_*` bindings to prune a self-join. Conditions beyond [Automatic collection](#collection-rewrite-rules):

- Every leaf input must be `PYTHON[ScanDAL] SCAN []` with no `n_rows` cap, and every join must use `validate="m:m"`.
- Unsupported operators anywhere in the plan disable key transfer, including `DataFrame` inputs, `pl.concat`, `with_row_index`, `explode`, `gather`, windows, `join_asof`, `join_where`, and Python callbacks.
- Join keys must come from two distinct scan occurrences as unchanged, matching-type integers up to 64 bits, excluding `Int128` and `UInt128`.
- Every participating scan must bind all of its pushed filters with no residual.
- Keys trace through plain references, renames, row-local filters, `.cache()`, `.set_sorted(...)`, unsliced local sorts, and plain column-key `.group_by(...)` with simple reductions (`pl.len()`, `count()`, `n_unique()`, `min()`, `max()`, non-decimal `sum()`).
- Tracing stops on a branch at `with_columns`, `.slice(...)`, computed expressions, or `full`, `cross`, and sliced joins. Joins below a `full`, `cross`, or sliced join still transfer keys.

## Semi-join build bounds

Under opt-in collection, ScanDAL materializes the right-hand build keys of a `semi` join in memory first and retains them for Polars to run the join, even under `engine="streaming"`. It attaches min/max pruning bounds from those keys to the left scan before Polars executes the join, enabling pruning on string, float, and integer keys including in-memory `DataFrame` builds ([Runtime filters](../internals/runtime-filters.md)).

```python
scandal.collect(
    orders.join(refunded_ids.lazy(), left_on="customer", right_on="id", how="semi"),
    engine="streaming",
)
```

Conditions beyond [Opt-in collection](#collection-rewrite-rules):

- No active [Join key pruning](#join-key-pruning) link on either scan. On a two-scan semi-join over integers up to 64 bits, join key pruning wires the scans first and supersedes this rewrite.
- Must be an unsliced `how="semi"` join with no extra predicate and `maintain_order` set to `"none"` or `"left"`.
- Keys must be plain matching-type column names (integers up to 64 bits, floats, or `String`) with no repeated column names on the right.
- Left input must be `PYTHON[ScanDAL] SCAN []`, and right input must be an unfiltered `df.lazy()` or `PYTHON[ScanDAL] SCAN []`.

## Semi-join push-through

When a `semi` join on a non-key column directly follows an `inner` join of two bare ScanDAL scans, `.join(...)` moves the `semi` join below the `inner` join onto the scan that owns that column. Because this happens during lazy-frame construction, it does not depend on visitor version `(16, 2)`. Moving `semi` below `INNER JOIN` makes it a subtree, so only `scandal.InMemoryEngine()` can then apply [Semi-join build bounds](#semi-join-build-bounds).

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

- Both inner-join inputs must be bare `PYTHON[ScanDAL] SCAN []` frames with disjoint column names and matching join key types.
- Neither input may have a prior `.filter(...)`, `.select(...)`, `.as_polars()`, or per-file schema alignment.
- Both joins must name one plain string column per side rather than a list, wildcard, `^` regex, or expression. Both must also use `validate="m:m"` and `maintain_order` set to `None` or `"none"`.
- The `semi` join must directly follow the inner join on a non-key column owned by one of the two scans.

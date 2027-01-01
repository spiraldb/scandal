# ScanDAL in Polars

The `scandal` Python package is the Polars adapter for ScanDAL, a library that reads columnar files and tables. It adds lazy scan functions to Polars 2.2 for Parquet, Vortex, Arrow IPC, Lance, DuckDB files, Iceberg, and Delta Lake. Scans run on both Polars' streaming and in-memory engines without changing Polars' defaults.

## Install and first query

Build from `python/scandal` with Rust, `protoc`, `maturin` (`>=1.10,<2`), Python 3.10+, and Polars 2.2:

```sh
cd python/scandal
maturin develop --release
```

Replace `pl.scan_parquet` with `scandal.scan_parquet` and write normal Polars queries:

```python
from datetime import date
import polars as pl
import scandal

orders = scandal.scan_parquet("s3://warehouse/orders/*.parquet")

refunds = (
    orders.filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
    .select("customer", "amount")
    .collect(engine="streaming")
)
```

Plain `.collect()` pushes filters, column pruning, unfiltered `head`, Top-N, and integer join key pruning. Use `scandal.collect(query, engine="streaming")` or `pl.Config(engine_affinity=scandal.StreamingEngine())` for the remaining pushdown rules.

| Rule | What moves into the scan |
| --- | --- |
| [Filters](#filters) | Row-local `&` filter conditions |
| [Projections](#projections) | Filter-only column omission, or `select` / `with_columns` |
| [Slices and gather](#slices-and-gather) | `head`, `slice`, and literal `gather` |
| [Explode](#explode) | Single-column list `explode` |
| [Top-N](#top-n) | `sort(...).head(n)`, `sort(...).slice(...)`, `top_k`, `bottom_k` |
| [Aggregates](#aggregates) | Scalar reductions and unordered partial `group_by` aggregates |
| [Integer join key transfer](#integer-join-key-transfer) | Matching integer join keys between scans |
| [Semi-join build bounds](#semi-join-build-bounds) | Min/max bounds from a semi-join build side |
| [Semi-join push-through](#semi-join-push-through) | Semi-join on a non-key column moved below an inner join |

## Seeing what was pushed down

Call `.explain()` to see what Polars hands to ScanDAL. For the five-column `orders` query above (`day`, `status`, `customer`, `amount`, `note`), `explain()` prints:

```text
simple π 2/2 ["customer", "amount"]
  PYTHON[ScanDAL] SCAN []
  PROJECT 4/6 COLUMNS
  SELECTION: (col("day") == 2026-03-14) & (col("status") == "refunded")
  INFO: parquet
```

`PYTHON[ScanDAL] SCAN []` and `INFO: parquet` confirm ScanDAL owns the scan and name the format. Per-file schema alignment, where files are scanned one at a time, prints plain `PYTHON SCAN []`.

`SELECTION:` is the filter Polars pushed; anything it cannot push stays above as a `FILTER` node (such as `col("amount") > col("amount").mean()`). At collection time, ScanDAL splits a row-local `SELECTION:` on `&`, runs supported conditions in the scan, and leaves the rest for Polars.

`PROJECT 4/6 COLUMNS` counts four requested columns out of six: your five columns plus an internal null column so `select(pl.len())` projects no physical columns (`PROJECT 1/6 COLUMNS`). With `simple π` right above this scan, ScanDAL omits `day` and `status` when you collect.

An unfiltered `.head(20)` prints `SLICE: Positive { offset: 0, len: 20 }`, a global order passed to Polars prints `hint.sorted(...)`, and [semi-join push-through](#semi-join-push-through) appears in `explain()`. Other rewrites run during `collect()`, so `.explain()` still prints Polars' original nodes for Top-N, aggregates, and joins.

## Settings

| Function | Format | Format arguments |
| --- | --- | --- |
| `scan_parquet(source, ...)` | Parquet | File options below |
| `scan_vortex`, `scan_arrow`, `scan_lance_file` | Vortex, Arrow IPC, Lance file | `glob=True` |
| `scan_duckdb(path, table, ...)` | DuckDB file | `table`, `glob` (`False` for a single existing local file path) |
| `scan_lance(path, ...)` | Lance table | `version` |
| `scan_iceberg(path, ...)` | Iceberg | `snapshot_id`, `ref`, or `timestamp` (Unix ms) |
| `scan_delta(path, ...)` | Delta Lake | `version` or `timestamp` (Unix ms) |

All scans accept local paths and `file://`, `s3://`, `gs://`, `az://`, or `http(s)://` URLs. Remote sources accept `storage_options`. For S3, GCS, and Azure, `credential_provider` accepts `"auto"`, `None`, or a callable returning `(dict, expiry_unix_secs)` with `None` for no expiry. File scans expand directories and globs lexically. Use a trailing `/` for remote directories and `glob=False` for literal wildcards. Remote URLs reject credentials, `?`, and `#`. HTTP listings need WebDAV.

| `scan_parquet` option | Default | Effect |
| --- | --- | --- |
| `n_rows`, `row_index_name`, `row_index_offset` | `None`, `None`, `0` | Pre-filter row cap, or row index |
| `hive_partitioning`, `hive_schema` | Auto on a single directory or `hive_schema` | Hive path columns |
| `include_file_paths` | `None` | File path column |
| `schema`, `missing_columns`, `extra_columns` | `None`, `"raise"`, `"raise"` | Override schema, `"insert"` nulls, `"ignore"` extras |

Hive partitions and paths bind as per-file constants; `schema`, `missing_columns="insert"`, `extra_columns="ignore"`, different schemas in the first and last files, or Hive columns in the expected schema switch to per-file schema alignment. `allow_missing_columns` raises `ArgumentRemovedError`.

| Collection call | Rules enabled | Scope |
| --- | --- | --- |
| `lf.collect(...)` | Filters, filter-only column omission, Top-N, integer join keys, semi-join push-through | `auto`, `streaming`, `in-memory` |
| `scandal.collect(lf, engine="streaming")` / `StreamingEngine()` | All rules | Whole queries rooted at a matching node |
| `scandal.collect(lf, engine="in-memory")` / `InMemoryEngine()` | All rules | Matching subtrees; materializes each subtree |
| `scandal.collect(lf)` (`engine="auto"`) | All rules | Wires integer join keys, rewrites the root query, runs `lf.collect()` |

Use `with pl.Config(engine_affinity=scandal.StreamingEngine()):` for a block of queries. Set `POLARS_MAX_THREADS` before importing Polars to cap worker threads; `POLARS_REGEX_SIZE_LIMIT` keeps `str.contains` in Polars.

## Pushdown rules

ScanDAL evaluates pushed filters and runtime filters from joins by combining statistics, dictionaries, and Bloom filters into in/out/maybe verdicts ([The evidence lattice](../internals/evidence.md)) and ordering filters and reads from measured storage speed ([One price for every decision](../internals/cost.md)). Plan rewrites beyond basic filters accept columns, string and boolean literals, integer literals up to 64 bits, finite floats, same-type integer or float `+`/`-`/`*`, comparisons, `&`/`|`, and unary `is_null`, `is_not_null`, `is_nan`, `is_not_nan`, and boolean `~`.

### Filters

Matches top-level `&` conditions in row-local filters passed to the scan ([`predicate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/predicate.rs)). Supported conditions cover comparisons (including exact decimals through precision 38), boolean and null/`NaN` checks, `is_between`, literal `is_in`, `struct.field`, safe casts, same-type integer or float `+`/`-`/`*`, literal `starts_with`/`ends_with`, `contains` with a literal or a Rust regex within the size limit, calendar parts, timezone conversions, and coarser timestamp casts.

```python
orders.filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("note").str.len_bytes() > 50))
```

```text
Before: Filter(day == 2026-03-14 AND note.str.len_bytes() > 50) -> Scan(orders)
After:  Filter(mask) -> Filter(note.str.len_bytes() > 50) -> Scan(orders, mask: day == 2026-03-14)
```

When it doesn't apply:
- Unsupported expressions stay in Polars. Supported sibling `&` conditions still push down in row-local filters.
- Window or reduction filters (`.over(...)`, `.mean()`) run over the full output in Polars.
- Setting `POLARS_REGEX_SIZE_LIMIT` keeps `str.contains` in Polars.
- When ScanDAL cannot prove an unpushed condition cannot fail, it returns the pushed conditions as a mask. Polars checks the remaining conditions before applying the mask.

### Projections

On `.collect()`, a simple column selection right above a single-use filtered scan omits filter-only columns. Under `scandal.collect` or a ScanDAL engine, `.select(...)` and `.with_columns(...)` run in the scan when all expressions are supported ([`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py)).

```python
orders.filter(pl.col("status") == "refunded").select("customer", "amount")
orders.select("customer", (pl.col("amount") * 2).alias("doubled"))
```

```text
Before: Select(customer, amount) -> Scan(orders: customer, amount, status; filter)
After:  Scan(orders: customer, amount; status omitted from output)

Before: Select(customer, amount * 2) -> Scan(orders: customer, amount)
After:  Scan(orders, project: customer, amount * 2)
```

When it doesn't apply:
- Filter-only column omission skips shared scans, scans with a row cap or unpushed filters, and frames unwrapped to a plain Polars `LazyFrame` with `as_polars()`.
- Computed projections require `scandal.collect` or a ScanDAL engine and stay in Polars if any expression is unsupported.
- Literal-only `.select(...)` stays in Polars.

### Slices and gather

Unfiltered `.head(n)` pushes down on every scan. Under `scandal.collect` or a ScanDAL engine, `.slice(offset, length)` and literal `.gather(...)` jump to needed row positions or stop after enough matches ([`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs); [positions and gather](../internals/positions.md)).

```python
orders.filter(pl.col("status") == "refunded").slice(50, 20)
orders.gather([42, 7, 42])
```

```text
Before: Slice(50, 20) -> Filter(status == "refunded") -> Scan(orders)
After:  Slice(50, 20) -> Scan(orders, filter: status == "refunded", stop after 70 rows)

Before: Gather([42, 7, 42]) -> Scan(orders)
After:  Scan(orders, take positions: [42, 7, 42])
```

When it doesn't apply:
- Negative offsets (`.slice(-100, 20)`) require an unfiltered file scan with a known row count and no row-address gaps or deleted rows.
- `gather` stays in Polars on table formats (Iceberg, Delta, Lance), filtered scans, columns gathered with different index lists, or positions outside the initial range of rows known to have no gaps or deletes. Negative indices require a known row count and no row-address gaps or deleted rows.

### Explode

Matches single-column `.explode("items")` over a scan under `scandal.collect` or a ScanDAL engine ([`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs)).

```python
orders.select("customer", "items").explode("items")
```

```text
Before: Explode(items) -> Scan(orders: customer, items)
After:  Scan(orders, explode: items, project: customer, items)
```

When it doesn't apply:
- Multi-column `.explode(["a", "b"])` checks equal lengths and raises on mismatches. ScanDAL’s side-by-side expansion would pad shorter lists with nulls.
- Unpushed filters.
- `empty_as_null=True, keep_nulls=False`; the other three flag pairs push down.

### Top-N

A sliced sort directly over an unordered `group_by` can pass leading grouping column names to the scan. An intervening filter on aggregate results or a computed sort expression prevents this rewrite. The [grouped cutoff](../internals/runtime-filters.md#grouped-top-n) keeps boundary ties for the final merge, sort and slice.

Matches `.sort(...).head(n)`, `.sort(...).slice(offset, n)`, `.top_k(...)`, and `.bottom_k(...)` over a scan, with an optional simple column selection above ([`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py)). Runs on `.collect()` without joins and under ScanDAL engines; ScanDAL skips files, row groups, and pages outside the top-N cutoff while Polars runs the final sort and slice (`maintain_order=True` preserves tie order).

```python
orders.filter(pl.col("amount") > 0).sort("amount", descending=True).head(20)
```

```text
Before: Sort(amount DESC, slice 0..20) -> Scan(orders, filter: amount > 0)
After:  Sort(amount DESC, slice 0..20) -> Scan(orders, filter: amount > 0, top 20 by amount DESC)
```

When it doesn't apply:
- Negative offsets, or `head`/`slice` below `.sort(...)`.
- Unsupported or nested sort keys, or unsupported filters.
- On plain `.collect()`, `as_polars()`, `background=True`, custom engines, or joins.

### Aggregates

Matches scalar `.select(...)` reductions and unordered `.group_by(...).agg(...)` over a scan under `scandal.collect` or a ScanDAL engine ([`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py); [aggregates](../internals/aggregates.md)). Pushes partial `pl.len()`, `count`, wrapping integer `sum`, and non-nested `min`/`max`, including `.filter(...)` and `when(...).then(...)` with null default (or `0` for integer `sum`).

```python
orders.group_by("customer").agg(
    pl.len().alias("n"),
    pl.col("amount").filter(pl.col("status") == "refunded").max().alias("max_refund"),
)
```

```text
Before: Aggregate(by customer: len, max(amount where status == "refunded")) -> Scan(orders)
After:  Aggregate(merge by k0: sum(a0), max(a1)) -> Scan(orders, partial aggregate by customer)
```

When it doesn't apply:
- `maintain_order=True`, `group_by_dynamic`, `rolling`, or sliced `group_by`.
- Float or decimal `sum`.
- Nested keys or `min`/`max`, `apply`, constant-only measures (`pl.lit(1).sum()`), or conditional `count` with non-null `otherwise`.

### Integer join key transfer

Matches joins between ScanDAL scans on unchanged, same-type integer keys up to 64 bits on `.collect()` and ScanDAL engines ([`_joins.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py); [runtime filters](../internals/runtime-filters.md)). Keys trace through row-local filters, plain selects and renames, caches, unsliced sorts on row-local expressions, `set_sorted`, and ordinary `group_by` with local `len`, `count`, `n_unique`, `min`, `max`, or non-decimal `sum`. When a scan finishes without error, it publishes its key set or range as a runtime filter without blocking the other side. Inner and semi joins share keys in both directions, left and anti joins prune the right scan, right joins prune the left scan, and only the preserved side passes keys across an outer join.

```python
orders.join(customers.filter(pl.col("region") == "EU"), left_on="customer", right_on="cust_id")
```

```text
Before: InnerJoin(customer == cust_id) -> [Scan(orders), Scan(customers, region == "EU")]
After:  InnerJoin(customer == cust_id) -> [Scan(orders, publish customer at EOF, prune by cust_id keys), Scan(customers, region == "EU", publish cust_id at EOF, prune by customer keys)]
```

When it doesn't apply:
- `validate != "m:m"`, `full`, `cross`, `join_asof`, or `join_where`.
- Slices, `with_row_index`, windows, `with_columns`, `pl.concat`, or schema callbacks.
- A shared scan cannot publish keys. It can use a runtime filter that applies to every use of that scan.
- `n_rows`, unpushed filters, or `as_polars()`.

### Semi-join build bounds

Matches unsliced `semi` joins (`maintain_order` `"none"` or `"left"`) on same-type integer, float, or string keys under `scandal.collect` or a ScanDAL engine, from a `DataFrame` or ScanDAL build scan ([`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py)). ScanDAL reads the build keys first and attaches min/max bounds to the left scan when both are available and finite. Polars runs the semi-join.

```python
orders.join(refunded_ids.lazy(), left_on="customer", right_on="id", how="semi")
```

```text
Before: SemiJoin(customer == id) -> [Scan(orders), DataFrame(refunded_ids)]
After:  SemiJoin(customer == id) -> [Scan(orders, prune by min..max of id), DataFrame(refunded_ids)]
```

When it doesn't apply:
- Non-`semi` joins, extra conditions, or other `maintain_order` values.
- Other or mismatched key types, or repeated column names in `right_on`.
- Scans already wired by integer join key transfer.

### Semi-join push-through

Matches two direct ScanDAL scans with disjoint columns in an unordered, unvalidated single-column same-type inner join, followed by a single-column `semi` join on a non-key column ([`_frame.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_frame.py)). Rewrites inside `.join(...)` to filter the scan that supplies that column first.

```python
orders.join(customers, left_on="customer", right_on="cust_id").join(
    eu_regions, left_on="region", right_on="r", how="semi"
)
```

```text
Before: SemiJoin(region == r) -> InnerJoin(customer == cust_id) -> [Scan(orders), Scan(customers)]
After:  InnerJoin(customer == cust_id) -> [Scan(orders), SemiJoin(region == r) -> Scan(customers)]
```

When it doesn't apply:
- Overlapping column names between the two scans.
- Multi-column or wildcard keys, `validate != "m:m"`, or `maintain_order` other than `None` or `"none"`.
- A semi-join on an inner join key.

## How the scan runs

ScanDAL keeps separate worker pools for local files and remote storage. Each pool uses `min(pl.thread_pool_size(), available CPUs)` threads (`POLARS_MAX_THREADS` caps it). Polars pulls batches from one Python iterator per scan, releasing the GIL while it waits for I/O and decoding.

Local-only scans run positional reads up to the worker count; remote URLs merge nearby byte ranges and tune concurrency from measured storage latency and throughput ([I/O scheduling](../internals/io.md)). Local scans share a 1 GiB metadata cache for footers, indexes, and dictionaries, while each remote source opened by `scandal.scan_*` keeps its own 1 GiB cache so credentials and endpoints stay isolated.

Scans share a soft 1 GiB working memory budget ([memory and caching](../internals/memory.md)). ScanDAL allocates decoded values with Polars' allocator and shares compatible Arrow buffers without copying.

Plain scans preserve file and row-group order. File scans set Polars' sorted flag for a compatible global order. Before reading and at EOF, ScanDAL checks local files whose versions it has recorded. Closing the iterator cancels the scan, aborts worker tasks and drops buffered batches.

## Limits

- Polars exposes no public hook for parent plans, join keys, ranking, or filter-only columns, so plan rewrites inspect the internal IR through `PyLazyFrame.visit()` and require visitor version `(16, 2)`, skipping other versions.
- `scandal.StreamingEngine()` rewrites whole queries only because streaming has no callback to replace an arbitrary subtree (`post_opt_callback` / `NodeTraverser::set_udf` runs on the in-memory executor); use `scandal.InMemoryEngine()` for subtrees under joins when materializing them is acceptable.
- Per-file schema alignment scans one file at a time without plan rewrites; unify schemas or use Iceberg, Delta, or Lance for schema evolution.
- `pl.align_frames` rejects a mix of ScanDAL and plain Polars frames. Call `frame.as_polars()`, then `scandal.collect(plan)` for whole-plan rewrites.
- `polars.io.plugins.register_io_source` (and `LazyFrame._scan_python_function`) has no row-estimate, statistics, runtime join filter, or parallel sequenced Arrow pull hook, so Polars orders joins without ScanDAL's statistics and only integer keys up to 64 bits transfer automatically; use `scandal.collect` for string or float semi-join bounds.
- Automatic Top-N and join key transfer skip `background=True`, `post_opt_callback`, and custom engines; collect synchronously on local engines or with `scandal.collect`.
- ScanDAL is read-only; use Polars' `sink_*` or `write_*` methods to write output.
- Replacing a local file after ScanDAL records its version fails the next validation. Open a new scan after updates, or use Iceberg, Delta, or Lance snapshots.

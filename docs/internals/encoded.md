# Staying encoded

Testing five strings and looking up a million small integers is much less work than expanding a million strings and testing each of them. ScanDAL keeps columns encoded through filters, functions, aggregates, and export, expanding them only when an operation needs plain values.

Each decoded column is a [Vortex](https://github.com/vortex-data/vortex) array. Whereas an Arrow array's type largely fixes its layout, a Vortex array has a type and, separately, an encoding: a dictionary, runs, a constant, bit-packed integers, or compressed strings, nested as needed. Operations can implement an encoding directly and fall back to plain values where none exists.

Every file format decodes into these same Vortex arrays in memory. A dictionary from a Parquet, Lance, Arrow, or DuckDB file becomes the same dictionary array, and everything after decoding is shared.

## Work per entry, lookup per row

On a dictionary or run-encoded column, the cost of a filter or function follows the number of entries or runs, while looking up codes and reading unencoded columns follow the number of rows.

Consider one unsplit 1,000,000-row Parquet row group of `orders` with no nulls and no statistics pruning, read by one DataFusion worker. The `status` column has five dictionary entries, two match across 200,000 rows, and `amount` holds integers:

```sql
SELECT lower(status), sum(amount)
FROM orders
WHERE status LIKE 'Ref%'
GROUP BY lower(status)
```

| Operation | Plain rows in DataFusion (model) | Group by code in ScanDAL |
| --- | ---: | ---: |
| Strings tested with `LIKE` | 1,000,000 | 5 |
| Strings converted by `lower` | 200,000 | 5 |
| Input strings hashed for grouping | 200,000 | 0 |
| Rows passed to DataFusion | 200,000 | 2 |
| Values of `amount` added | 200,000 | 200,000 |

*Table 1. Operation counts before the final merge for one unsplit row group. The model column assumes plain-string filtering in the scan followed by grouping in DataFusion.*

Grouping indexes a five-slot array by code and reads the two output strings from `lower`'s result. When a row group splits across workers or pages, each piece may convert the entries again and emit partial groups for DataFusion to merge.

![The example query on a dictionary of five entries and its codes](../assets/staying-encoded-light.svg#only-light)
![The example query on a dictionary of five entries and its codes](../assets/staying-encoded-dark.svg#only-dark)

*Figure 1. The query on nine rows. Each row costs a lookup of its code, and an addition if it passes.*

## Filters

For a filter on one dictionary column, we test the entries once and reuse the result across every page sharing that dictionary. A null code has no index, so we test `NULL` separately, and a valid code can also point to a null entry. Both produce `NULL`. If nothing matches, we skip the code pages ([The evidence lattice](evidence.md)). Otherwise each row checks its code against the entry results.

A dictionary may hold entries that no remaining row uses. An unused matching entry merely costs us the shortcut, while an entry that raises an error is worse: a zero that no live row refers to would make `12 / x > 2` fail on a valid query. We therefore evaluate a filter on the entries only if it cannot fail.

How we represent matching entries depends on surviving rows and entry count. If one entry matches or misses, we compare codes directly with that index and skip any lookup table. Otherwise we expand the entry bitmask into a byte-per-entry table so each code probes one byte, except when fewer rows remain than entries. Below that point, allocating a byte table larger than the selection costs more than probing the bitset directly.

A run-encoded column is compared once per run. For small offsets from a common base, we subtract the base from the constant rather than adding it to every row. On FSST-compressed strings, equality compresses the constant and compares compressed bytes.

## Functions

A single-column function can run on dictionary entries or run values while codes and run ends stay unchanged. On a dictionary, the same limits apply: the function cannot fail on an unused entry, and entries cannot outnumber rows. Nulls bypass the entries, so on a nullable column the function must return null for null.

For a returned column, we keep transformed entries with the dictionary and share them across pages.

## Aggregates

A sum avoids plain values whenever file statistics settle it or the encoding has a direct kernel. Vortex's `Sum` and `SumV2` kernels multiply a run's value by its length and a constant by its row count for both integers and floats. For checked 64-bit integers, we expand and add when the sum could overflow. `MIN` and `MAX` also run on dictionaries, runs, and other encodings.

Grouping by one dictionary column indexes accumulators by code instead of hashing values. On Parquet without a filter, `SELECT status, count(*) ... GROUP BY status` counts codes straight from RLE headers without unpacking a column of codes: a run of repeated codes adds its length to one counter, and bit-packed blocks unpack a few codes at a time. [Aggregates](aggregates.md) covers when to group in the scan.

When the host permits regrouping floating-point additions ([Aggregates](aggregates.md)), grouped scans accumulate float sums directly in dictionary-indexed slots and fold integer-to-float casts over constants. Without that permission, we emit one partial per row so the host can add each group’s values in order.

## Handing over to the host

Because DuckDB has constant, sequence, and dictionary vectors, the [DuckDB adapter](../engines/duckdb.md) passes on constants and dictionaries directly. When fewer rows survive than entries, it may copy values instead. It turns runs into a dictionary vector of run values, or a constant for a batch inside one run, so DuckDB's operators keep using the encoding.

[DataFusion](../engines/datafusion.md) and Polars expect flat Arrow arrays, so export selects surviving rows, expands dictionaries, and widens decimals where Arrow asks. See [Decoding](decoding.md#decoding-with-the-selection) for one-pass expansion of non-null fixed-width columns and general conversion of nulls and nested types.

## Limits

The Vortex reader keeps file arrays as written. The Parquet, Lance, and Arrow readers keep dictionaries, while Parquet's delta and byte-stream-split pages decode to plain values. The DuckDB file reader keeps string dictionaries and unpacks compressed integers.

A function runs in the scan only if the [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") passes it down. The DuckDB adapter pushes down functions in filters, grouping keys, measures, and whole supported `SELECT` lists, including comparisons, logic, string predicates, and other native expressions ([Projections](../reference/duckdb-pushdown.md#projections)). Per-column projection also pushes string lengths, list lengths, and infallible integer casts. Unsupported expressions stay in DuckDB, which applies them to the dictionary vector.

Source: [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/dict_filter.rs), [`project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/project.rs), [`group_by/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/group_by), [`exporter/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/exporter).

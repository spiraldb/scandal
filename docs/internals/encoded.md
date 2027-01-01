# Staying encoded

Most readers expand a dictionary or run-length column before filtering, transforming or aggregating it. Testing five strings and looking up a million small integers is much less work than building a million strings and testing each of them. We keep columns encoded through those operations and expand them only when an operation needs plain values.

Each decoded column is a [Vortex](https://github.com/vortex-data/vortex) array. Whereas an Arrow array's type largely fixes its layout, a Vortex array has a type and, separately, an encoding: a dictionary, runs, a constant, bit-packed integers or compressed strings, nested as needed. Operations can implement an encoding directly and fall back to plain values where none exists.

This is Vortex in memory for every file format: a dictionary from a Parquet, Lance, Arrow or DuckDB file becomes the same dictionary array, and everything after decoding is shared.

## Work per entry, lookup per row

On a dictionary or run-encoded column, the cost of a filter or a function follows the number of entries or runs. Looking up codes and reading unencoded columns still follow the number of rows.

Consider a 1,000,000-row Parquet row group of `orders` with no nulls, read by one DataFusion worker. The `status` column has five dictionary entries, two match across 200,000 rows, and `amount` holds integers:

```sql
SELECT lower(status), sum(amount)
FROM orders
WHERE status LIKE 'Ref%'
GROUP BY lower(status)
```

| Operation | Group decoded rows in DataFusion | Group by code in ScanDAL |
| --- | ---: | ---: |
| Strings tested with `LIKE` | 1,000,000 | 5 |
| Strings converted by `lower` | 200,000 | 5 |
| Input strings hashed for grouping | 200,000 | 0 |
| Rows passed to DataFusion | 200,000 | 2 |
| Values of `amount` added | 200,000 | 200,000 |

*Table 1. Work before the final merge. Both sides filter in the scan; the first then passes plain strings to DataFusion.*

Grouping indexes a five-slot array by code and reads the two output strings from `lower`'s result. When a row group splits across workers or pages, each piece may convert the entries again and emit partial groups for DataFusion to merge.

![The example query on a dictionary of five entries and its codes](../assets/staying-encoded-light.svg#only-light)
![The example query on a dictionary of five entries and its codes](../assets/staying-encoded-dark.svg#only-dark)

*Figure 1. The query on nine rows. Each row costs a lookup of its code, and an addition if it passes.*

## Filters

For a filter on one dictionary column, we test the entries once and reuse the result across every page sharing that dictionary. A null has no entry, so we test `NULL` separately. If nothing matches, we skip the code pages ([The evidence lattice](evidence.md)). Otherwise each row looks up its code.

A dictionary may hold entries that no remaining row uses. An unused entry that matches merely costs us the shortcut, and the codes are tested as usual. An entry that raises an error is worse. If a dictionary contains a zero that no live row refers to, evaluating `12 / x > 2` on the entries would raise an error that the query doesn't have. We therefore evaluate a filter on the entries only if it cannot fail.

A dictionary stops paying once fewer rows remain than entries. A table indexed by code is then larger than the data it serves. Below that point, filter lookups probe a bitset instead of a byte per entry. If only one entry matches or misses, we compare codes directly with it and skip the table.

A run-encoded column is compared once per run. For small offsets from a common base, we subtract the base from the constant rather than adding it to every row. On FSST-compressed strings, equality compresses the constant and compares compressed bytes.

## Functions

A single-column function can run on dictionary entries or run values while codes and run ends stay unchanged. On a dictionary, the same limits apply: the function cannot fail on an unused entry, and entries cannot outnumber rows. Nulls bypass the entries, so on a nullable column the function must also return null for null.

For a returned column, we keep the transformed entries with the dictionary and share them across pages.

## Aggregates

A sum avoids plain values whenever file statistics settle it or the encoding has a direct kernel. Vortex's `Sum` and `SumV2` kernels multiply a run's value by its length and a constant by its row count for both integers and floats. For checked 64-bit integers, we expand and add when the sum could overflow. `MIN` and `MAX` also run on dictionaries, runs and several other encodings.

Grouping by one dictionary column indexes accumulators by code instead of hashing values. On Parquet without a filter, `SELECT status, count(*) … GROUP BY status` counts codes without writing them out as a column. A run of repeated codes adds its length to one counter. [Aggregates](aggregates.md) covers when to group in the scan.

A floating-point sum uses a stored total only when the host permits regrouping additions and the statistic's `NaN` handling agrees. That same permission enables direct dictionary-indexed float sums in grouped scans and constant folding of integer-to-float casts. Without it, grouped float sums gather per-group lists and fall back to the aggregate function directly.

## Handing over to the host

Because DuckDB has constant, sequence and dictionary vectors, the [DuckDB adapter](../engines/duckdb.md) can pass on constants and dictionaries. When fewer rows survive than the dictionary has entries, it may copy the values instead. It turns runs into a dictionary vector of run values, or a constant for a batch inside one run, so DuckDB's operators keep using the encoding.

[DataFusion](../engines/datafusion.md) and Polars expect Arrow arrays, so export selects surviving rows, expands dictionaries and widens decimals where Arrow asks. For compatible numbers, dates and decimals without nulls, one pass writes into the final buffer. Strings, nested types and columns with nulls use Vortex's general Arrow conversion.

## Limits

The Vortex reader keeps file arrays as written. The Parquet, Lance and Arrow readers keep dictionaries, while Parquet's delta and byte-stream-split pages decode to plain values. The DuckDB file reader keeps string dictionaries and unpacks compressed integers.

An encoded column can pin memory when a few surviving rows keep a large page alive. When fewer than half the rows survive, we check whether copying them frees the rest.

A function runs in the scan only if the [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") passes it down. The DuckDB adapter pushes down functions in filters, grouping keys and measures. Most functions that appear only in the final `SELECT` list stay in DuckDB, which applies them to the dictionary vector. String and list lengths are exceptions.

Source: [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/project.rs), [`group_by/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by), [`exporter/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/exporter).

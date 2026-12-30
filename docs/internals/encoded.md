# Staying encoded

Files store columns compressed. A status column with five distinct values is kept as five strings and a small integer per row, and a sorted column as runs of equal values. Most readers undo this first and compute on the plain values afterwards. That is often the more expensive order: testing five strings and looking up a million small integers is much less work than building a million strings and testing each of them.

ScanDAL keeps a column in its compressed form for as long as it can. We filter it, apply functions to it and aggregate it in that form, and decode at the end, for the rows that are left. This works because of what a decoded column is in ScanDAL. It is an array from [Vortex](https://github.com/vortex-data/vortex), a library for compressed columns in memory. An Arrow array has a type, and with few exceptions the type fixes how the values are laid out. A Vortex array has a type and, separately, an encoding: a dictionary, runs, a constant, integers packed into a few bits, compressed strings, and others, which can be nested. An operation such as a comparison or a sum can have its own implementation for each encoding, and falls back to decoding where there is none.

This is Vortex in memory, and the files needn't be Vortex files. A dictionary in a Parquet, Lance, Arrow or DuckDB file becomes the same dictionary array. The reader of each format hands over what the file already contains, and everything after that point is shared.

## An example

Consider this query in DataFusion, with one worker thread, over one Parquet row group with 1,000,000 rows. The `status` column has a dictionary of five strings, and 200,000 rows pass the filter.

```sql
SELECT lower(status), sum(amount)
FROM orders
WHERE status LIKE 'Ref%'
GROUP BY lower(status)
```

| Operation | On decoded values | On encoded values |
| --- | ---: | ---: |
| Strings tested with `LIKE` | 1,000,000 | 5 |
| Strings converted by `lower` | 200,000 | 5 |
| Strings hashed for grouping, in the scan | 200,000 | 0 |
| Rows left for the host to merge | 200,000 | 2 |
| Values of `amount` added | 200,000 | 200,000 |

*Table 1. Work for one row group with 5 distinct statuses, of which 2 pass the filter.*

The filter and `lower` each run once per dictionary entry. Every row still has its code looked up, which costs far less than a comparison of strings. Grouping uses the integer codes as positions in a small array and never looks at a string. Only the sum is the same on both sides, since the values of `amount` don't repeat in this example. When a row group is divided into several pieces, for more workers or for its pages, each piece converts its five entries and returns its own two groups, and the host merges a few more rows.

The table also shows why it's worth pushing functions and aggregates into a scan. The *host*, which is the query engine that ScanDAL runs inside, could compute the same result, but usually it would first receive 200,000 decoded strings.

<!-- FIGURE staying-encoded: Two horizontal tracks from file to host vector. Top track (dictionary column `status`): dictionary (5 entries) + codes -> Filter (`LIKE 'Ref%'`) tests 5 entries once into a 5-bit mask and probes codes -> Function (`lower(status)`) pushes onto the 5 entries -> Grouping indexes a 6-slot direct array by code and emits 2 partial rows -> Hand-over emits a DuckDB dictionary vector over cached entries or gathers surviving rows in one pass into Arrow. Bottom track (run-end column `amount` in a Vortex file): flat segment (`RunEnd` with r runs) -> Filter compares once per run and expands booleans -> Function pushes onto run values -> Sum multiplies each run value by its run length -> Hand-over emits a DuckDB constant vector inside one run or a dictionary vector over cached run values, and materializes surviving rows for Arrow. Caption: Columns stay encoded through filter, function, and aggregate, decoding only when a kernel lacks an encoded path or the host needs flat vectors. -->

## Filters

For a dictionary column, we evaluate the condition on the entries and remember which of them match. The result serves every page that shares the dictionary. It may settle the matter before any codes are read: if no entry matches, no row can, and the pages are skipped ([The evidence lattice](evidence.md)). Otherwise we look up each row's code in the set of matching entries.

A dictionary may hold entries that no remaining row uses, and this limits what can be done with it. An unused entry that matches merely costs us the shortcut, and the codes are tested as usual. An entry that makes the condition fail is worse. If a dictionary contains a zero that no live row refers to, evaluating `12 / x > 2` on the entries would raise an error that the query doesn't have. We therefore evaluate a filter on the entries only if it cannot fail.

A dictionary also stops paying when few rows are left. With fewer rows than entries, a table indexed by code would be larger than the data it serves. That is the point where we change the method:

| Operation | At least as many rows as entries | Fewer rows than entries |
| --- | --- | --- |
| Look up matching entries | one byte per entry | one bit per entry |
| Group by code | an array indexed by code | a hash table over the codes present |
| Keep a filtered page of numbers | filter the codes, keep the dictionary | copy the values, drop the dictionary |

*Table 2. How the number of rows decides what happens to a dictionary.*

Vortex files hold more encodings than dictionaries, and their columns arrive in the scan as they were written. Comparisons then work on each encoding in its own way. A column of runs is compared once per run. A column stored as small offsets from a common base has the base subtracted from the constant instead of added to every value. For strings compressed with FSST, a test for equality compresses the constant and compares compressed bytes.

## Functions

A function of one column is applied to the dictionary entries, or to the values of the runs, and the codes stay as they are. The conditions are the ones we met with filters: the function must not fail on an entry that no row uses, there should be no more entries than rows, and if the codes can be null, the function has to return null for null.

In a projection the result is kept with the dictionary and shared between *pages*, the pieces of a column that are decoded on their own, and between batches of output. `SELECT lower(status)` over our row group calls `lower` five times, and its result is still a dictionary column when it leaves the scan.

## Aggregates

A sum over integers has three chances to avoid the values. If the exact sum is stored in the file, we use it. If not, we ask Vortex for an implementation that fits the encoding: a run contributes its value multiplied by its length, and a constant column needs one multiplication. Only when there is no such implementation, or the sum could overflow, do we decode the batch and add its values. `MIN` and `MAX` have implementations for dictionaries, runs and a few other encodings.

Grouping by a single dictionary column works on codes, as in the example. If we know that every entry is used, `SELECT DISTINCT status` is answered by the dictionary itself. [Aggregates and UNNEST](aggregates.md) describes when grouping within the scan is worthwhile at all.

Other cases do decode. Floating-point sums depend on the order of the additions, so they are computed row by row. Grouping by several plain columns needs the values too.

## Handing over to the host

At the end the rows go into the host's own vectors, through that host's *adapter*, the code that connects ScanDAL to it. Sometimes the host has a vector of the same shape, and then nothing is decoded. DuckDB has constant, sequence and dictionary vectors. The DuckDB adapter passes constants and dictionaries on as they are, and turns runs into a dictionary vector whose entries are the values of the runs. DuckDB's own operators can then profit from the encoding again.

DataFusion and Polars receive Arrow arrays. Here the work left is to select the surviving rows, look up their dictionary values and widen decimals where Arrow asks for it. For numbers, dates and decimals without nulls, we do this in a single pass that writes into the final buffer. Strings, nested types and columns with nulls go through Vortex's general conversion to Arrow.

## Limitations

How much stays encoded depends on the reader. Vortex files keep all their encodings. The Parquet, Lance and Arrow readers keep dictionaries. The DuckDB file reader keeps them for strings and decodes compressed numbers at once. In Parquet, delta and byte-stream-split pages are decoded as soon as they are read.

An encoded result can also hold on to more memory than it needs, since a few rows may refer to a large page. Before a filtered batch leaves the scan, we compare what it keeps alive with what it contains, and copy the part it needs if that is smaller.

Finally, a function can only be evaluated in the scan if the adapter passes it on. The DuckDB adapter doesn't translate `lower`, for example, so the query above benefits in full only in DataFusion.

Source: [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`dict_projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_projection.rs), [`project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/project.rs), [`integer_sum/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/integer_sum/mod.rs), [`group_by/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by), [`prepare.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/prepare.rs), [`arrow.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/arrow.rs), [`exporter/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/exporter).

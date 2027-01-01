# What is supported

ScanDAL reads files and tables. It does not write data, compact files or manage catalogs. A reader errors when it needs an unsupported file feature, table feature or storage scheme. In Vortex and Arrow IPC, an unsupported column or struct sibling fails only when a query reads it. An unsupported query operator stays in the [host](reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop."), which runs it on the rows ScanDAL returns.

## File formats

Five file formats ship in `scandal_formats::defaults()`. All five support random-access reads by row position through [`Gather`](internals/positions.md) when the Rust `gather` feature is enabled.

| Capability | Parquet | Vortex | Lance (`.lance`) | DuckDB (`.duckdb`) | Arrow IPC |
| --- | --- | --- | --- | --- | --- |
| Requirements | — | — | — | Checkpointed file, `table` name required | Little-endian files only |
| Projection | Columns, struct subfields | Columns, struct subfields | Columns, struct subfields | Columns only | Columns, struct subfields |
| Statistics | Row-group and page min/max, null counts | File and zone min/max, null counts, non-float sums | Constant pages only | Table and segment min/max, null presence | Batch null counts |
| Finer read units | Pages (offset index) | `Zoned`, `Chunked` layouts | Mini-block chunks, full-zip rows | Row-group segments | Record batches |
| Bloom / dict pruning | Split-block Bloom filters, all-dict chunks | `vortex.dict` | Page dictionaries | String `Dictionary`, `DictFsst` | Shared IPC dictionaries |
| Nested types | Struct, list, fixed-size list, map, Variant | Struct, list, list view, flat nested arrays | Struct, list, fixed-size list, map, blob | — | Struct, list, list view, flat fixed-size list |
| Row positions | File-local `0..n` | File-local `0..n` | File-local `0..n` | Sparse | File-local `0..n` |

Multi-file directory addresses can have gaps between files in every format, including Parquet. DuckDB also leaves gaps within a file for deleted rows.

Format limits:

- **Parquet:** rejects encrypted footers, external `file_path` chunks and LZO compression.
- **Vortex:** rejects unrecognized layout encodings.
- **Lance (`.lance`):** rejects format v1 files, v2.0 legacy pages and v2.3 planar pages.
- **DuckDB (`.duckdb`):** requires a checkpointed file without non-empty WALs and a `table` name. A path alone fails.
  - *File state:* accepts storage versions 64 to 69 and legacy 999. Rejects encrypted files and vector sizes other than 2048.
  - *Schema:* rejects `DEFAULT` and `GENERATED` columns, nested and other unmapped types, and `DECIMAL` precision above 38.
  - *Compression:* rejects `Chimp`, `Patas` and `PforDelta`.
- **Arrow IPC:** little-endian files only, on little-endian hosts. Rejects IPC streams.
  - *Types:* rejects `Map`, `RunEndEncoded`, `Union`, nested extension types, and fixed-size lists with nested or dictionary children.
  - *Compression:* accepts only LZ4 frame and Zstd.

## Table formats

To read an Iceberg table on S3, supply a storage location through your engine with access to the metadata, data and delete files. Position delete files and v3 Puffin deletion vectors work. Equality deletes, v2 Puffin vectors and encrypted snapshots do not. None of the table formats include a catalog client. Each opens from a storage location and resolves data files through the registered file readers in `Formats`. See [DataFusion](engines/datafusion.md), [DuckDB](engines/duckdb.md) and [Polars](engines/polars.md) for location forms, credentials and snapshot options.

For Iceberg, pass a direct metadata JSON path (`.json` or `.json.gz`) or a table directory containing `metadata/`. A directory must contain a unique versioned metadata file for the chosen version. `version-hint.text` selects a version. Without it, ScanDAL uses the highest version if it is unique.

| Capability | Iceberg | Delta Lake | Lance |
| --- | --- | --- | --- |
| Snapshots | Current, or choose one: `snapshot_id`, `ref`, `timestamp` (ms) | Latest, or choose one: `version`, `timestamp` (ms) | Latest or `version` |
| Partition pruning | Manifest list, manifest, file | Partition constants | — |
| File statistics | Manifest bounds, null counts | Log min/max, null counts | — |
| Deletes | Position delete files, v3 Puffin vectors | Inline Z85, Roaring64 vector files | Roaring bitmaps, Arrow IPC files |
| Schema evolution | Field IDs, name mapping, defaults | Column mapping (`none`, `name`, `id`), added nulls | Manifest field IDs, added nulls |
| Type promotion | Int, float, fixed-scale decimal | Int, float, fixed-scale decimal | — |
| Metadata source | Metadata JSON, versioned `metadata/` | `_delta_log` checkpoints, JSON commits | `_versions/*.manifest` |

Iceberg partition pruning handles `identity`, `bucket`, `truncate` and `year`/`month`/`day`/`hour` transforms. Delta file statistics can exclude files independently of partition constants.

Format limits:

- **Iceberg:** accepts format versions 2 and 3 only. Rejects equality deletes, v2 Puffin deletion vectors, and encrypted snapshots, manifests or files.
- **Delta Lake:** accepts `minReaderVersion` 1 to 3 and Parquet providers only. Rejects reader features other than `columnMapping`, `deletionVectors`, `timestampNtz`, `v2Checkpoint`, `typeWidening` and `typeWidening-preview`.
- **Lance:** rejects data or deletion files stored under an external base and data overlays.

## Engines

| Capability | [DataFusion](engines/datafusion.md) | [DuckDB](engines/duckdb.md) | [Polars](engines/polars.md) |
| --- | --- | --- | --- |
| Version | 56.0 | 2.0 | >= 2.2 |
| Remote stores | Any `object_store` on `RuntimeEnv` | DuckDB `FileSystem` | `s3://`, `gs://`, `az://`, `http(s)://` |
| Store setup | Register store on `RuntimeEnv` | Load extension (`httpfs`), set secrets | `storage_options` or `credential_provider` |
| Filters | Partly: exact and inexact pushdown | Partly: static and complex expressions | Partly: row-local `AND` conditions |
| [Runtime filters](reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") | Partly: dynamic join and Top-N filters | Partly: int, string, date, decimal joins | Partly: integer keys, semi-join bounds |
| Aggregates | Partly: scalar, grouped, `FILTER`, `DISTINCT` | Partly: scalar, grouped, `FILTER`, `DISTINCT` | Partly: opt-in scalar and grouped |
| Top-N | Partly: supported leading sort keys | Partly: stable infallible leading keys | Partly: `sort` slice, `top_k`, `bottom_k` |
| `UNNEST` / `explode` | Partly: single-column depth-1 list | Partly: single-column `UNNEST` | Partly: opt-in single-column `explode` |
| Positions | Partly: `take` and position inner joins | Partly: position column, `take`, inner joins | Partly: opt-in literal `gather` |
| Custom formats | Rust `Formats` ([file](extend/file-format.md), [table](extend/table-format.md)) | Rust `register_formats` only | Rust `Host::new`, fixed in Python |
| Pushdown reference | [DataFusion](reference/datafusion-pushdown.md) | [DuckDB](reference/duckdb-pushdown.md) | [Polars](reference/polars-pushdown.md) |

DataFusion and Polars share `scandal-store`, which sends `If-Match` and object version preconditions when the store supplies them.

In DataFusion, install the optimizer rules with `register_rules` to push down aggregates, Top-N, `UNNEST` and position joins. Other helpers such as `register_rules_with_aggregates` install subsets.

In Polars, run opt-in pushdowns through `scandal.collect`, `scandal.StreamingEngine` or `scandal.InMemoryEngine`. `scandal.StreamingEngine` rewrites recognized whole plans, while `scandal.InMemoryEngine` can also replace subtrees. Automatic Top-N, join key transfer and opt-in rewrites require Polars' internal visitor version `(16, 2)` and turn off on any other visitor version.

## Platforms

The default `scandal-duckdb` build downloads prebuilt DuckDB libraries for Linux (GNU), macOS and Windows (MSVC) on `x86_64` and `aarch64`. CI tests Linux `x86_64` only.

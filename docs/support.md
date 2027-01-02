# What is supported

ScanDAL reads files and tables. It does not write data, compact files or manage catalogs. Readers error on unsupported file features, table features or storage schemes. In Vortex and Arrow IPC, an unsupported column or struct sibling fails only when read. Unsupported query operators stay in the [host](reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.").

## File formats

Five file formats ship in `scandal_formats::defaults()`, all supporting random access through [`Gather`](internals/positions.md) under the `gather` feature.

| Capability | Parquet | Vortex | Lance (`.lance`) | DuckDB (`.duckdb`) | Arrow IPC |
| --- | --- | --- | --- | --- | --- |
| Requirements | — | — | — | Checkpointed file, `table` name | Little-endian files only |
| Projection | Columns, struct subfields | Columns, struct subfields | Columns, struct subfields | Columns only | Columns, struct subfields |
| Statistics | Row-group and page min/max, null counts | File and zone min/max, null counts, sums | Constant pages only | Table and segment min/max, null presence | Batch null counts |
| Finer read units | Pages (offset index) | `Zoned`, `Chunked` | Mini-block chunks, full-zip rows | Row-group segments | Record batches |
| Bloom / dict pruning | Split-block Bloom, all-dict chunks | `vortex.dict` | Page dictionaries | String `Dictionary`, `DictFsst` | Shared IPC dictionaries |
| Nested types | Struct, list, fixed-size list, map, Variant | Struct, list, list view, flat nested | Struct, list, fixed-size list, map, blob | — | Struct, list, list view, flat fixed-size list |
| [Row positions](internals/positions.md) | File-local `0..n` | File-local `0..n` | File-local `0..n` | Sparse | File-local `0..n` |

Row positions are physical root addresses in one pinned plan, not live ordinals or stored IDs. Directories and Iceberg or Delta tables reserve a `2^40`-row stride per file, DuckDB leaves gaps for deletes, and Lance tables address rows by fragment layout rather than Lance dataset row IDs.

- **Parquet:** rejects encrypted footers, external `file_path` chunks and LZO.
- **Vortex:** rejects unrecognized layout encodings.
- **Lance (`.lance`):** rejects v1 files, v2.0 legacy pages and v2.3 planar pages.
- **DuckDB (`.duckdb`):** requires a checkpointed file without non-empty WALs and a `table` name. Accepts storage versions 64–69 and legacy 999, vector size 2048. Rejects encryption, `DEFAULT`/`GENERATED` columns, nested/unmapped types, `DECIMAL` precision > 38, and `Chimp`, `Patas`, `PforDelta`.
- **Arrow IPC:** little-endian files on little-endian hosts, LZ4 frame or Zstd only. Rejects streams, `Map`, `RunEndEncoded`, `Union`, nested extensions, and fixed-size lists with nested or dictionary children.

## Types

Formats project into Vortex `DType`. DataFusion and Polars export via Vortex Arrow conversion, while DuckDB maps to `LogicalType`. Pushed expression eligibility lives in each pushdown reference.

| Type family | DuckDB export | DataFusion / Polars |
| --- | --- | --- |
| Primitives, UTF-8, binary | Booleans, 8–64-bit ints, `f32`/`f64`, `VARCHAR`, `BLOB` | All via Arrow |
| Decimals | Precision up to 38 | Arrow `Decimal` |
| Temporal and zones | `DATE`, `TIME` (`us`/`ns`), naive `s`/`ms`/`us`/`ns`, UTC `TIMESTAMP_TZ` (`us`/`ns`). Rejects `Duration`, `Date(ms)`, `Time(s/ms)`, zoned `s`/`ms` | Arrow temporal types |
| Maps and extensions | `MAP`, `UUID`, spatial `GEOMETRY`. Rejects `FixedSizeBinary`, `Variant`, `Union`, unknown extensions | Vortex Arrow conversion |

## Table formats

Table formats include no catalog client. Each opens from a storage location and reads data files through registered file readers in `Formats`. See [DataFusion](engines/datafusion.md), [DuckDB](engines/duckdb.md) and [Polars](engines/polars.md) for URL forms, credentials and selectors.

| Capability | Iceberg | Delta Lake | Lance |
| --- | --- | --- | --- |
| Snapshots | Current, or one of `snapshot_id`, `ref`, `timestamp` (ms) | Latest, or one of `version`, `timestamp` (ms) | Latest or `version` |
| Metadata discovery | Direct `.json`/`.json.gz`, or `metadata/` via `version-hint.text` or unique highest version | `_delta_log/` checkpoints and JSON commits, consulting `_last_checkpoint` on ties | `_versions/*.manifest`, highest parsed manifest version |
| Partition pruning | Manifest list, manifest, file | Partition constants | — |
| File statistics | Manifest bounds, null counts | Log min/max, null counts | — |
| Deletes | Position delete files, v3 Puffin vectors | Inline Z85, Roaring64 vectors | Roaring bitmaps, Arrow IPC |
| Schema evolution | Field IDs, name mapping, defaults | Column mapping (`none`, `name`, `id`), added nulls | Manifest field IDs, added nulls |
| Type promotion | Int, float, fixed-scale decimal | Int, float, fixed-scale decimal | — |

For Iceberg, ScanDAL requires a unique file at the hinted version. From a Hadoop file such as `v2.metadata.json`, it follows consecutive Hadoop versions in the same listing until the first gap. UUID filenames do not extend the sequence. Competing files at any version reached cause an error. Without a hint, ScanDAL uses the unique highest version. A direct metadata path pins that file and bypasses discovery.

Iceberg partition pruning supports `identity`, `bucket`, `truncate` and `year`/`month`/`day`/`hour`. Delta file statistics prune independently of partition constants.

- **Iceberg:** v2 and v3 only. Rejects equality deletes, v2 Puffin vectors, and encrypted snapshots, manifests or files.
- **Delta Lake:** `minReaderVersion` 1–3, Parquet only. Rejects reader features beyond `columnMapping`, `deletionVectors`, `timestampNtz`, `v2Checkpoint`, `typeWidening` and `typeWidening-preview`.
- **Lance:** rejects external data or deletion bases and data overlays.

## Engines

| Capability | [DataFusion](engines/datafusion.md) | [DuckDB](engines/duckdb.md) | [Polars](engines/polars.md) |
| --- | --- | --- | --- |
| Version | 56.1 | 2.0 | >= 2.2 |
| Remote stores | Any `object_store` on `RuntimeEnv` | DuckDB `FileSystem` | `s3://`, `gs://`, `az://`, `http(s)://` |
| Store setup | Register on `RuntimeEnv` | Load `httpfs`, set secrets | `storage_options` or `credential_provider` |
| Filters | Static and complex expressions | Static and complex expressions | Row-local `AND` conditions |
| [Runtime filters](reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") | Dynamic join and Top-N filters | Int, string, date, decimal joins | Integer keys, semi-join bounds |
| Aggregates | Scalar, grouped, `FILTER`, `DISTINCT` | Scalar, grouped, `FILTER`, `DISTINCT` | Opt-in, plus grouped under sliced sort |
| Top-N | Supported leading sort keys | Stable infallible leading keys | `sort` slice, `top_k`, `bottom_k` |
| `UNNEST` / `explode` | Depth-1 list, including side-by-side lists | Depth-1 `UNNEST`, including side-by-side lists | Opt-in single-column `explode` |
| Positions | `take` and position inner joins | Position column, `take`, inner joins | Opt-in literal `gather` |
| Custom formats | Rust `Formats` ([file](extend/file-format.md), [table](extend/table-format.md)) | Rust `register_formats` only | Rust `Host::new`, fixed in Python |
| Pushdown reference | [DataFusion](reference/datafusion-pushdown.md) | [DuckDB](reference/duckdb-pushdown.md) | [Polars](reference/polars-pushdown.md) |

Every pushdown row covers a supported subset, detailed in its reference. DataFusion and Polars share `scandal-store`, sending `If-Match` and version preconditions when supplied.

DataFusion pushes physical and runtime filters into eligible scans by default. Call `register_rules` for aggregate, Top-N, `UNNEST`, and position join pushdown.

In Polars, standalone aggregates need `scandal.collect`, `scandal.StreamingEngine` or `scandal.InMemoryEngine`, while an eligible unordered `group_by` under a sliced column-name sort aggregates on ordinary `collect`. `StreamingEngine` rewrites whole plans, `InMemoryEngine` also replaces subtrees, and automatic or opt-in collection rewrites require visitor version `(16, 2)`.

## Platforms

Default `scandal-duckdb` builds download prebuilt DuckDB libraries for Linux (GNU), macOS and Windows (MSVC) on `x86_64` and `aarch64`. CI tests Linux `x86_64` only.

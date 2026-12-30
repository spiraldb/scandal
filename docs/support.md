# Supported formats, tables and engines

ScanDAL reads files and tables; it does not write data, compact files, or manage catalogs. Unsupported file or table features and storage schemes fail with an error. Unsupported query operators stay in the query engine ScanDAL runs inside (the host), which runs them on the rows ScanDAL returns.

## File formats

Five file formats ship in the default bundle, [`scandal_formats::defaults`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/src/lib.rs). Unsupported Arrow IPC and Vortex struct fields fail only when requested; other format limits fail on open or read. Every format supports random-access reads by row position via [`Gather`](internals/positions.md).

| Capability | Parquet | Vortex | Lance (`.lance`) | DuckDB (`.duckdb`) | Arrow IPC |
| --- | --- | --- | --- | --- | --- |
| Projection | Columns, struct subfields | Columns, struct subfields | Columns, struct subfields | Columns only | Columns, struct subfields |
| Statistics | Row-group, page min/max, null counts | File, zone min/max, null counts, non-float sums | Constant pages only | Table, segment min/max, null presence | Batch null counts (non-dict, non-extension) |
| Page-level pruning | Offset, column indexes | `Zoned`, `Chunked` layouts | Mini-block, full-zip row selection | Row-group segments | Record batches |
| Bloom / dict pruning | Split-block Bloom filters, all-dictionary column chunks | Dictionaries (`vortex.dict`) | Page dictionaries | String `Dictionary`, `DictFsst` | Shared IPC dictionaries |
| Nested types | Struct, list, fixed-size list, map, Variant | Struct, list, list view, flat nested arrays | Struct, list, fixed-size list, map, blob | None | Struct, list, list view, flat fixed-size list |
| Not read (error) | Encrypted footers, external `file_path`, LZO | Unrecognized layouts | v1 files, v2.0 legacy, v2.3 planar pages | Versions outside 64–69 (except 999), encryption, vector size other than 0 (default) or 2048, non-empty `.wal`, `.wal.checkpoint` or `.wal.recovery`, `DEFAULT`/`GENERATED`, nested types, Chimp/Patas/PforDelta, decimal > 38 | IPC streams, big-endian, `Map`, `RunEndEncoded`, `Union`, nested extensions, nested/dict fixed-size-list children, codecs outside LZ4 frame/Zstd |
| Row positions (`Gather`) | Dense (`0..n`) | Dense (`0..n`) | Dense (`0..n`) | Sparse (gaps from deletes) | Dense (`0..n`) |

## Table formats

Table formats read snapshot metadata from storage and resolve data files through the [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) registry of readers. Refused features fail with an error on open, manifest resolution or read.

| Capability | Iceberg | Delta Lake | Lance |
| --- | --- | --- | --- |
| Snapshots / time travel | Current, `snapshot_id`, `ref`, `timestamp` (ms) | Latest, `version`, `timestamp` (ms) | Latest, `version` |
| Partition pruning | Manifest-list, manifest, file (`identity`, `bucket`, `truncate`, `year`/`month`/`day`/`hour`) | File partition constants, min/max stats | None |
| Delete kinds | Position delete files, v3 Puffin deletion vectors | Inline Z85, file-backed Roaring64 vectors | Roaring bitmaps, Arrow IPC array files |
| Schema evolution | Field IDs, `schema.name-mapping.default`, safe name match, defaults, promotions | Column mapping (`none`, `name`, `id`), added nullable columns, int/float/fixed-scale decimal widening | Manifest field IDs across fragment files, missing nullable fields as null |
| Catalogs | None; metadata JSON, `version-hint.text` | None; `_delta_log` checkpoints, JSON commits | None; `_versions/*.manifest` |
| Refused (error) | Format v1, equality deletes, encrypted snapshots/files, v2 Puffin vectors | `minReaderVersion` outside 1–3, non-Parquet providers, unsupported reader features or type changes | External `base_id`, overlays, unsupported manifest reader flags |

## Engines

Each engine's adapter connects that host to ScanDAL and pushes supported operators down; the host runs the rest. See [DataFusion](engines/datafusion.md), [DuckDB](engines/duckdb.md), and [Polars](engines/polars.md) for optimizer rules and expression limits. In Polars, opt-in plan rewrites (for operators beyond basic filters and Top-N) run through `scandal.collect`, `StreamingEngine`, and `InMemoryEngine`.

| Capability | DataFusion | DuckDB | Polars |
| --- | --- | --- | --- |
| Versions | 56.0 | 2.0 | >= 2.2 (rewrites that inspect the plan need Polars' internal visitor version `(16, 2)`) |
| Remote stores | Any `object_store` on `RuntimeEnv` | DuckDB `FileSystem`, optional async threads | `s3://`, `gs://`, `az://`, `http(s)://` via `object_store` |
| Filters | Exact, inexact pushdown; rest in DataFusion | Static, complex pushdown; rest in DuckDB | Top-level per-row `AND` conditions; rest in Polars |
| [Runtime filters](internals/runtime-filters.md) | Dynamic join filters, deferred multi-partition probe open | Integer prefix-range; string, date, decimal vector lookup | Cross-scan integer key transfer, semi-join bounds under visitor `(16, 2)` |
| Aggregates | Scalar, grouped, `FILTER`, `DISTINCT`, left-join count preaggregation | Scalar, grouped, `FILTER`, single-branch `CASE`, metadata-only | Partial `len`, `count`, wrapping int `sum`, `min`/`max`, conditional measures via opt-in engines |
| Top-N | `ORDER BY ... LIMIT` with expression keys | Stable infallible keys; partial prefixes keep ties for DuckDB | `sort` with a nonnegative slice offset, `top_k`/`bottom_k` on `ScanFrame` (returned by `scandal.scan_*` without per-file schema alignment) and opt-in engines; Polars sorts winners |
| `UNNEST` | Single-column depth-1 list | Single-column `UNNEST` | Single-column `explode` (except `empty_as_null=True, keep_nulls=False`) via opt-in engines |
| Positions | `ScandalTable::take` (row-position lookup), inner equality join on `UInt64` row position | `file_row_number` / `position`, `scandal_take_*`, inner equality join on `UBIGINT` row position | Literal-index `gather` on unfiltered gap-free prefixes via opt-in engines |
| Custom formats | Rust `Formats` ([file](extend/file-format.md), [table](extend/table-format.md)) | Rust `register_formats`; none in SQL | Rust `scandal_polars::Host::new`; Python bundles `defaults()` |

With any other Polars visitor version, automatic Top-N, key transfer, and opt-in rewrites turn off, and Polars runs them.

## Object stores and local platforms

DataFusion and Polars share the `scandal-store` crate for local and `object_store` range reads with `If-Match` or version checks when supplied by the store. DuckDB uses its `FileSystem` and can run remote reads on its async threads. Unknown schemes or unregistered stores fail with an error.

Local reads in `scandal-store` use `pread` on Unix (also `preadv2` with `RWF_NOWAIT` on Linux ext4/XFS) and `seek_read` on Windows. Arrow IPC requires little-endian machines. The default DuckDB build fetches prebuilt libraries for Linux (GNU), macOS and Windows (MSVC) on x86_64 and aarch64. CI tests Linux x86_64 only.

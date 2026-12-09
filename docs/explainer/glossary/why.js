// Glossary entries owned by why.html. Only the why chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("why", {
  "footer": { def: "The metadata block at the end of a Parquet or Vortex file: schema, the byte location of every column chunk, and statistics. A reader fetches it before it can plan any other read.", where: "why.html#pushdown", code: "" },
  "row-group": { def: "A horizontal slice of a Parquet file, holding one column chunk per column.", where: "why.html#pushdown", code: "" },
  "column-chunk": { def: "The contiguous bytes of one column within one Parquet row group. It is the unit a reader fetches when it projects a column, and it is split into pages.", where: "why.html#pushdown", code: "" },
  "page": { def: "The unit Parquet encodes and compresses inside a column chunk. An optional page index stores per-page statistics and offsets; page boundaries differ from column to column.", where: "why.html#pushdown", code: "" },
  "statistics": { def: "Summaries a file stores for a run of rows of one column, such as minimum, maximum, null count and NaN count. A reader compares them with a filter to skip rows without reading them.", where: "why.html#pushdown", code: "ZoneStats" },
  "projection": { def: "The set of columns a query needs from a table. A reader that honours it fetches and decodes only those columns.", where: "why.html#deep", code: "" },
  "predicate-pushdown": { def: "Handing a query's filter to the reader so it can skip data that cannot match: by statistics, by page index, or by decoding filter columns first and the rest only for passing rows.", where: "why.html#pushdown", code: "" },
  "operator-pushdown": { def: "Moving an operator that sits directly on a scan, such as a limit, top-K, aggregate, runtime join filter, key probe, merge or delete, into the layer that reads the format, so it uses the format's metadata and layout.", where: "why.html#deep", code: "" },
  "zone": { def: "Any contiguous run of rows for which a file stores statistics: a Parquet row group or page, an ORC stripe, a Vortex block. The unit at which statistics can skip data.", where: "why.html#zones", code: "" },
  "get": { def: "One HTTP request to an object store, and one round trip. A GET can carry several merged byte ranges; how a reader merges them decides how many GETs it pays for.", where: "why.html#pushdown", code: "" },
  "ttfb": { def: "The fixed delay before a storage request starts returning data. The simulated S3 store used for every S3 number in this explainer charges 50 ms per request.", where: "why.html#pushdown", code: "" },
  "request": { def: "What a query engine sends a scan engine: the projection and filter plus the operators it pushes down, such as a limit, order, aggregates from statistics or runtime filters.", where: "why.html#boundary", code: "Blueprint" },
  "batch": { def: "A group of rows, typically a few thousand, of the requested columns, handed from a reader to the engine in one call. The engine's operators run on batches, not single rows.", where: "why.html#deep", code: "Progress::Batch" },
  "scan-engine": { def: "The layer below a query engine that owns the operators near the data for any format: skipping, I/O scheduling, decoding, limits, aggregates from statistics, runtime filters, probes, merges and deletes. ScanDAL is the one described here.", where: "why.html#boundary", code: "Scan" },
  "query-engine": { def: "The system that turns SQL or a dataframe program into a plan and runs it, such as DataFusion, DuckDB, ClickHouse, Velox or Spark. It keeps joins, aggregation above the scan, and its own vector format.", where: "why.html#boundary", code: "" }
});

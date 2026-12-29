SCANDAL_GLOSSARY.define("why", {
  "residual": { def: "A test that the query engine still evaluates. Advisory pruning lets the host keep its own exact filter and final limit.", where: "contract.html#deep" },
  "footer": { def: "File metadata at the end of an object. A format parses the trailing suffix in a Cell to discover structure, byte ranges and statistics.", where: "why.html#pushdown", code: "Cell::trailer" },
  "row-group": { def: "A horizontal slice of a Parquet file, holding one column chunk per column.", where: "why.html#pushdown", code: "" },
  "column-chunk": { def: "The pages for one physical column in a Parquet row group. The Parquet reader exposes it as a coarse chunk with optional page-index refinement.", where: "why.html#pushdown", code: "" },
  "page": { def: "A unit of encoding and compression within a column. Boundaries can differ across columns, and a format can expose finer pages via refinement.", where: "why.html#pushdown", code: "" },
  "statistics": { def: "Summaries of values in a region, such as minimum, upper bound, null count, NaN count or exact sum. A format answers for its statistics.", where: "why.html#pushdown", code: "ZoneTable" },
  "projection": { def: "The output expressions for qualifying rows. ScanDAL prunes unused fields and splits expressions along dictionaries and lists.", where: "why.html#deep", code: "Emit::Project" },
  "predicate-pushdown": { def: "Giving the scan a filter so it can prune regions with evidence and evaluate remaining tests before decoding projected columns.", where: "why.html#pushdown", code: "Query::filter" },
  "operator-pushdown": { def: "Delegating projection expressions, filters, aggregates, Top-N, limits or UNNEST to the scan under the query engine’s semantics.", where: "contract.html#deep", code: "Query" },
  "zone": { def: "A contiguous range of row positions described by one entry in a ZoneTable—such as a row group, a Parquet page or a Vortex zone.", where: "why.html#zones", code: "Zone" },
  "get": { def: "One HTTP range request to an object store. Multiple GETs can overlap in time.", where: "why.html#pushdown", code: "" },
  "ttfb": { def: "Elapsed time from starting a read until the first bytes arrive.", where: "why.html#pushdown", code: "LinkEstimate::latency_ns" },
  "request": { def: "The bound Query a host passes to Scan::open: visible row selection, exact filter, output Emit, ordering and Wanted limit or advice.", where: "why.html#boundary", code: "scan::Query" },
  "batch": { def: "A delivered chunk of rows with its physical RowSet, Arrow/Vortex ArrayRef, starting row and monotonic sequence number.", where: "contract.html#deep", code: "scan::Batch" },
  "scan-engine": { def: "The sans-I/O core that turns a format Plan and host Query into scheduled work and pulled reads, uniformly across hosts and formats.", where: "why.html#boundary", code: "scan::Scan" },
  "query-engine": { def: "The host system that lowers SQL expressions, supplies workers and storage I/O, and consumes batches or partial aggregates.", where: "why.html#boundary", code: "" }
});

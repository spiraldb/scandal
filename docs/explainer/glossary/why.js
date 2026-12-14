SCANDAL_GLOSSARY.define("why", {
  "residual": { def: "A test that the query engine still evaluates. A prefilter that permits false positives leaves the engine responsible for checking the remaining candidates.", where: "contract.html#deep" },
  "footer": { def: "File metadata at the end of an object. In Parquet it locates column chunks and can supply statistics before data reads.", where: "why.html#pushdown", code: "" },
  "row-group": { def: "A horizontal slice of a Parquet file, holding one column chunk per column.", where: "why.html#pushdown", code: "" },
  "column-chunk": { def: "The pages for one physical column in a Parquet row group. The Parquet reader maps selected positions to the pages that contain them.", where: "why.html#pushdown", code: "" },
  "page": { def: "A unit of encoding and compression within a Parquet column chunk. An optional index supplies offsets and bounds for each page. Boundaries can differ across columns.", where: "why.html#pushdown", code: "" },
  "statistics": { def: "Summaries of values in a region, such as a minimum, maximum or null count. A format can expose these as facts about a column or a computed expression.", where: "why.html#pushdown", code: "ZoneStats" },
  "projection": { def: "The expressions that produce the output fields. ScanDAL uses their dependencies to prune unused inputs, including the elements of a list when only its length is needed.", where: "why.html#deep", code: "" },
  "predicate-pushdown": { def: "Giving the scan a predicate so it can exclude regions or filter individual rows before returning results.", where: "why.html#pushdown", code: "" },
  "operator-pushdown": { def: "Delegating a computation to the scan under the query engine’s semantics. The agreement can cover projection expressions, predicates, aggregation, ordering and limits.", where: "contract.html#deep", code: "" },
  "zone": { def: "A contiguous range of positions described by a common set of statistics. One zone can correspond to a Parquet row group, a page or a Vortex block.", where: "why.html#zones", code: "" },
  "get": { def: "One HTTP request for an object or byte range. Multiple GETs can overlap in time.", where: "why.html#pushdown", code: "" },
  "ttfb": { def: "Elapsed time from submitting a request until the first bytes arrive.", where: "why.html#pushdown", code: "" },
  "request": { def: "The engine’s offer of requirements and hints. Its agreement with the scan determines which operators the engine keeps.", where: "why.html#boundary", code: "operator::scan::ScanRequest" },
  "batch": { def: "A group of rows presented to the engine as equal-length vectors. A batch boundary need not coincide with a storage boundary.", where: "contract.html#deep", code: "ScanWorkerProgress::Batch" },
  "scan-engine": { def: "The component that plans and executes a scan from a query request and a layout. It uses evidence and selections to choose among operations exposed by the format.", where: "why.html#boundary", code: "operator::scan::Scan" },
  "query-engine": { def: "The system that plans and executes the complete query. It delegates operations to the scan under an agreed contract and retains the remaining operators.", where: "why.html#boundary", code: "" }
});

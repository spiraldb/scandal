// Glossary registry for The ScanDAL Explainer explainer. Global: window.SCANDAL_GLOSSARY.
//
// This file seeds every frozen slug as a stub { term, chapter, group, def: "", where, code }.
// Each chapter fills its own slugs in glossary/<chapter>.js:
//
//   SCANDAL_GLOSSARY.define("plan", {
//     falsify: { def: "A statistic proves no row in a zone can match a conjunct, so the zone is skipped.",
//                where: "plan.html#falsify", code: "FalsifyExpr" }
//   });
//
// Fields: term (display name), def (at most 40 words, plain text), where (chapter.html#section where
// it is defined), code (Rust symbol, optional; feeds "Types in the code"), group (glossary section).
// `define` warns on unknown slugs and on slugs owned by another chapter; it never throws.
// Only WP0 adds slugs. `define` and `entries` are non-enumerable, so Object.keys(SCANDAL_GLOSSARY)
// lists slugs only.
(function () {
  "use strict";

  // Glossary sections (glossary.html renders them in this order).
  var GROUPS = [
    { id: "storage", title: "Storage and formats" },
    { id: "planning", title: "Planning" },
    { id: "execution", title: "Execution" },
    { id: "io", title: "I/O and memory" },
    { id: "engines", title: "Engine terms" },
    { id: "method", title: "Measurement" }
  ];

  // slug: [term, owning chapter, group, code symbol]
  var SEED = {
    // ch1 why.html
    "footer": ["footer", "why", "storage"],
    "row-group": ["row group", "why", "storage"],
    "column-chunk": ["column chunk", "why", "storage"],
    "page": ["page", "why", "storage"],
    "statistics": ["statistics", "why", "storage"],
    "projection": ["projection", "why", "planning"],
    "predicate-pushdown": ["predicate pushdown", "why", "planning"],
    "operator-pushdown": ["operator pushdown", "why", "planning"],
    "zone": ["zone", "why", "storage"],
    "get": ["GET (round trip)", "why", "io"],
    "range-request": ["range request", "evidence", "method"],
    "ttfb": ["time to first byte (TTFB)", "why", "io"],
    "request": ["scan request", "why", "planning"],
    "batch": ["batch", "why", "execution"],
    "scan-engine": ["scan engine", "why", "engines"],
    "query-engine": ["query engine", "why", "engines"],
    // ch2 vortex.html
    "array": ["array", "vortex", "storage", "ArrayRef"],
    "encoding": ["encoding", "vortex", "storage"],
    "canonical": ["canonical form", "vortex", "storage"],
    "dictionary": ["dictionary encoding", "vortex", "storage"],
    "run-end": ["run-end encoding", "vortex", "storage"],
    "for": ["frame of reference (FoR)", "vortex", "storage"],
    "bit-packing": ["bit-packing", "vortex", "storage"],
    "alp": ["ALP", "vortex", "storage"],
    "fsst": ["FSST", "vortex", "storage"],
    "layout": ["layout", "vortex", "storage"],
    "segment": ["segment", "vortex", "storage"],
    "zone-map": ["zone map", "vortex", "storage"],
    "compressed-domain": ["compressed-domain evaluation", "vortex", "storage"],
    "vector": ["vector (engine vector format)", "vortex", "engines"],
    "lowerer": ["lowerer", "vortex", "planning"],
    // ch3 interface.html
    "blueprint": ["blueprint", "interface", "planning", "Blueprint"],
    "conjunct": ["conjunct", "interface", "planning"],
    "row-space": ["row space (retired)", "interface", "planning", "RowSpace"],
    "plan": ["plan (IR)", "interface", "planning", "enum Plan"],
    "lowering": ["lowering", "interface", "planning"],
    "leaf": ["leaf", "interface", "planning", "LeafNode"],
    "lazy-node": ["lazy node", "interface", "planning", "LazyNode"],
    "zone-source": ["zone source (retired)", "interface", "planning", "ZoneSource"],
    "evidence-source": ["evidence source", "interface", "planning", "EvidenceSource"],
    "emit": ["emit", "interface", "planning", "Emit"],
    "plan-sequence": ["sequence node", "interface", "planning", "PlanSequence"],
    "compute-work": ["compute work", "interface", "execution", "ComputeWork"],
    "field-table": ["field table", "interface", "planning", "FieldTable"],
    "wrapper-node": ["wrapper node", "interface", "planning"],
    "driver": ["driver", "interface", "execution"],
    "progress": ["progress", "interface", "execution", "Progress"],
    "blocked": ["blocked (waiter)", "interface", "execution", "Progress::Blocked"],
    "sans-io": ["sans-IO", "interface", "io"],
    "host-adapter": ["host adapter", "interface", "engines"],
    "order-mode": ["order mode", "interface", "execution", "OrderMode"],
    // ch4 plan.html
    "scout": ["scout", "plan", "planning", "Scout"],
    "lease": ["lease", "plan", "planning", "Lease"],
    "falsify": ["falsify", "plan", "planning", "FalsifyExpr"],
    "satisfy": ["satisfy", "plan", "planning", "SatisfyExpr"],
    "exact-statistic": ["exact statistic", "plan", "planning"],
    "satisfy-mask": ["satisfy mask (retired)", "plan", "planning"],
    "runtime-filter": ["runtime filter", "plan", "planning", "DynamicFilter"],
    "zero-io-aggregate": ["zero-I/O aggregate", "plan", "planning"],
    "aggregate-pushdown": ["aggregate pushdown", "plan", "planning"],
    "top-k": ["top-K", "plan", "planning"],
    "cutoff": ["cutoff", "plan", "planning"],
    "row-set": ["row set", "plan", "planning", "RowSet"],
    // ch5 execution.html
    "morsel": ["morsel", "execution", "execution"],
    "worker": ["worker", "execution", "execution", "Worker"],
    "frontier": ["frontier", "execution", "execution", "Frontier"],
    "work-stealing": ["work stealing", "execution", "execution"],
    "cursor": ["cursor", "execution", "execution", "Cursor"],
    "lease-phase": ["lease phase", "execution", "execution", "LeasePhase"],
    "late-materialization": ["late materialization", "execution", "execution"],
    "selection-mask": ["selection mask", "execution", "execution"],
    "conjunct-ordering": ["adaptive conjunct ordering", "execution", "execution", "ConjunctEwmaTable"],
    "column-cache": ["column cache", "execution", "execution", "ColumnCache"],
    "dict-pushdown": ["dictionary pushdown", "execution", "execution"],
    "order-buffer": ["order buffer", "execution", "execution", "OrderBuffer"],
    "flight": ["flight (deduplicated read)", "execution", "execution", "FlightTable"],
    "pipeline-slot": ["pipeline slot", "execution", "execution"],
    "run-ahead": ["run-ahead window", "execution", "execution"],
    "compute-unit": ["compute unit", "execution", "execution", "ComputeWork"],
    "offsets": ["offsets", "execution", "storage"],
    "rep-def-levels": ["repetition and definition levels", "execution", "storage"],
    // ch6 io.html
    "io-intent": ["I/O intent", "io", "io", "IoIntent"],
    "announce": ["announce", "io", "io", "IoIntent::Announce"],
    "physical-read": ["physical read", "io", "io", "PhysicalRead"],
    "coalescing": ["coalescing", "io", "io", "Coalescer"],
    "gap": ["gap", "io", "io"],
    "in-flight-budget": ["in-flight budget", "io", "io", "IoLimits"],
    "pioneer": ["pioneer priority", "io", "io", "Priority::Pioneer"],
    "scope": ["scope", "io", "io"],
    "prefetch-gate": ["prefetch gate", "io", "io"],
    "detach": ["detach", "io", "io"],
    "pinned-tier": ["pinned tier", "io", "io"],
    "s3-fifo": ["S3-FIFO", "io", "io", "S3FifoCache"],
    "io-pump": ["I/O pump", "io", "io", "SharedIoPump"],
    "host-driver": ["host driver", "io", "io", "HostIoDriver"],
    "bdp": ["bandwidth-delay product", "io", "io"],
    "amplification-guard": ["amplification guard", "io", "io"],
    "gap-slab": ["gap slab", "io", "io"],
    "scan-runtime": ["scan runtime", "io", "io", "ScanRuntime"],
    "block-cache": ["block cache", "io", "io"],
    "memory-placement": ["memory placement", "io", "io", "MemoryPlacement"],
    // ch7 patterns.html
    "point-lookup": ["point lookup", "patterns", "execution"],
    "wave": ["wave", "patterns", "execution"],
    "sorted-probe": ["sorted probe", "patterns", "execution", "SortedProbe"],
    "semi-join": ["semi-join", "patterns", "engines"],
    "anti-join": ["anti-join", "patterns", "engines"],
    "gallop": ["gallop", "patterns", "execution", "ZoneGallop"],
    "k-way-merge": ["K-way merge", "patterns", "execution", "Merge"],
    "loser-tree": ["loser tree", "patterns", "execution", "LoserTree"],
    "passthrough-zone": ["passthrough zone", "patterns", "execution"],
    "merge-policy": ["merge policy", "patterns", "execution", "MergePolicy"],
    "positional-delete": ["positional delete", "patterns", "storage"],
    "deletion-vector": ["deletion vector", "patterns", "storage"],
    "split": ["split", "patterns", "planning", "Splitter"],
    // ch8 evidence.html
    "geomean": ["geometric mean", "evidence", "method"],
    // Engine terms (glossary only; used in Internals)
    "execution-plan": ["ExecutionPlan", "glossary", "engines", "datafusion::physical_plan::ExecutionPlan"],
    "physical-expr": ["PhysicalExpr", "glossary", "engines", "datafusion::physical_expr::PhysicalExpr"],
    "table-provider": ["TableProvider", "glossary", "engines", "datafusion::catalog::TableProvider"],
    "dynamic-filter-expr": ["DynamicFilterPhysicalExpr", "glossary", "engines", "DynamicFilterPhysicalExpr"],
    "table-function": ["table function", "glossary", "engines", "duckdb::TableFunction"],
    "data-chunk": ["DataChunk", "glossary", "engines", "duckdb::DataChunk"],
    "pipeline": ["pipeline (DuckDB)", "glossary", "engines", "duckdb::Pipeline"],
    "nvme": ["NVMe", "glossary", "method"],
    "elementary-interval": ["elementary interval", "glossary", "planning"],
    "ragged-bounds": ["ragged bounds", "glossary", "planning", "ZoneBounds::Ragged"]
  };

  var CHAPTER_HREF = {
    why: "why.html", vortex: "vortex.html", interface: "interface.html", plan: "plan.html",
    execution: "execution.html", io: "io.html", patterns: "patterns.html", evidence: "evidence.html",
    glossary: "glossary.html", index: "index.html"
  };

  var G = {};
  Object.keys(SEED).forEach(function (slug) {
    var s = SEED[slug];
    G[slug] = { term: s[0], chapter: s[1], group: s[2], def: "", where: CHAPTER_HREF[s[1]] || "", code: s[3] || "" };
  });

  Object.defineProperty(G, "groups", { value: GROUPS, enumerable: false });
  Object.defineProperty(G, "define", {
    enumerable: false,
    value: function define(chapter, entries) {
      Object.keys(entries || {}).forEach(function (slug) {
        var add = entries[slug] || {};
        var cur = G[slug];
        if (!cur) {
          console.warn("[glossary] unknown slug \"" + slug + "\" from " + chapter + ".js; new slugs go through WP0. Added anyway.");
          cur = G[slug] = { term: slug, chapter: chapter, group: "planning", def: "", where: CHAPTER_HREF[chapter] || "", code: "" };
        } else if (cur.chapter !== chapter) {
          console.warn("[glossary] slug \"" + slug + "\" is owned by " + cur.chapter + ", defined by " + chapter + ".");
        }
        ["term", "def", "where", "code", "group"].forEach(function (k) { if (add[k] !== undefined) cur[k] = add[k]; });
        var words = (cur.def || "").trim().split(/\s+/).filter(Boolean).length;
        if (words > 40) console.warn("[glossary] \"" + slug + "\" definition has " + words + " words (max 40).");
      });
    }
  });

  window.SCANDAL_GLOSSARY = G;

  // Definitions owned by the glossary page (engine terms used in Internals blocks).
  G.define("glossary", {
    "execution-plan": { where: "glossary.html#g-execution-plan", def: "DataFusion's physical operator trait. A scan is an ExecutionPlan that returns one stream of Arrow record batches per output partition; optimizer rules rewrite trees of them." },
    "physical-expr": { where: "glossary.html#g-physical-expr", def: "DataFusion's executable expression over Arrow batches: a column reference, comparison or function call. Filters pushed into a scan arrive as PhysicalExprs and are translated into the scan engine's predicate." },
    "table-provider": { where: "glossary.html#g-table-provider", def: "DataFusion's table trait. Its scan method receives the projection, filters and limit and returns an ExecutionPlan; supports_filters_pushdown declares which filters the provider applies exactly." },
    "dynamic-filter-expr": { where: "glossary.html#g-dynamic-filter-expr", def: "DataFusion's filter expression whose predicate changes while the query runs. A hash join's build side or a TopK operator updates it, and a scan reads the current version on later batches." },
    "table-function": { where: "glossary.html#g-table-function", def: "DuckDB's extension point for a function that produces a table, such as read_parquet. Bind resolves the schema, init sets up global and per-thread state, and each call fills one DataChunk." },
    "data-chunk": { where: "glossary.html#g-data-chunk", def: "DuckDB's unit of data between operators: one vector per column, up to 2,048 rows by default. A vector may be flat, constant, dictionary, sequence, FSST-compressed or shredded." },
    "nvme": { where: "glossary.html#g-nvme", def: "A local solid-state drive attached over PCIe. Results labelled NVMe read local files, so first-byte latency is microseconds rather than the tens of milliseconds of object storage." },
    "elementary-interval": { where: "glossary.html#g-elementary-interval", def: "A row range between two consecutive boundaries in the union of every filtered column's zone or page boundaries. Each column's statistics cover it whole, so all conjuncts can be checked against it." },
    "ragged-bounds": { where: "glossary.html#g-ragged-bounds", def: "Zone boundaries that differ per column, as Parquet pages do. Pruning cuts them into elementary intervals and weakens page statistics soundly onto each sub-range." },
    "pipeline": { where: "glossary.html#g-pipeline", def: "DuckDB's unit of parallel execution: a chain of operators from a source to a sink. Threads pull work from the source's global state, so a scan's parallelism is the work it can hand out." }
  });
})();

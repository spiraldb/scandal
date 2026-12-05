// Glossary registry for The Vortex Scan Engine explainer. Global: window.SCANDAL_GLOSSARY.
//
// Each chapter fills its own slugs in glossary/<chapter>.js:
//   SCANDAL_GLOSSARY.define("plan", { falsify: { def: "...", where: "plan.html#falsify", code: "StatsRewriteRule::falsify" } });
(function () {
  "use strict";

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
    // ch1 why.html (formats, Vortex working representation, host boundary)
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
    "ttfb": ["time to first byte (TTFB)", "why", "io"],
    "request": ["scan request", "why", "planning", "Blueprint"],
    "batch": ["batch", "why", "execution", "Progress::Batch"],
    "scan-engine": ["scan engine", "why", "engines", "Scan"],
    "query-engine": ["query engine", "why", "engines"],
    "array": ["array", "why", "storage", "ArrayRef"],
    "encoding": ["encoding", "why", "storage"],
    "canonical": ["canonical form", "why", "storage", "Canonical"],
    "dictionary": ["dictionary encoding", "why", "storage", "DictArray"],
    "run-end": ["run-end encoding", "why", "storage"],
    "for": ["frame of reference (FoR)", "why", "storage"],
    "bit-packing": ["bit-packing", "why", "storage"],
    "alp": ["ALP", "why", "storage"],
    "fsst": ["FSST", "why", "storage"],
    "layout": ["layout", "why", "storage", "LayoutRef"],
    "segment": ["segment", "why", "storage", "SegmentId"],
    "zone-map": ["zone map", "why", "storage"],
    "compressed-domain": ["compressed-domain evaluation", "why", "storage"],
    "vector": ["vector (engine vector format)", "why", "engines"],
    "lowerer": ["lowerer", "why", "planning", "VortexLayoutLowerer"],
    "host-adapter": ["host adapter", "why", "engines"],
    "execution-plan": ["ExecutionPlan", "why", "engines", "datafusion::physical_plan::ExecutionPlan"],
    "physical-expr": ["PhysicalExpr", "why", "engines", "datafusion::physical_expr::PhysicalExpr"],
    "table-provider": ["TableProvider", "why", "engines", "datafusion::catalog::TableProvider"],
    "table-function": ["table function", "why", "engines", "duckdb::TableFunction"],
    "data-chunk": ["DataChunk", "why", "engines", "duckdb::DataChunk"],
    "pipeline": ["pipeline (DuckDB)", "why", "engines", "duckdb::Pipeline"],

    // ch2 plan.html (Plan IR, traits, Blueprint, EvidenceSource, ROI gate, DynamicFilter, aggregates)
    "blueprint": ["blueprint", "plan", "planning", "Blueprint"],
    "conjunct": ["conjunct", "plan", "planning", "CompiledConjunct"],
    "field-mask": ["field mask", "plan", "planning", "FieldMask"],
    "plan": ["plan (IR)", "plan", "planning", "enum Plan"],
    "lowering": ["lowering", "plan", "planning"],
    "leaf": ["leaf", "plan", "planning", "LeafNode"],
    "lazy-node": ["lazy node", "plan", "planning", "LazyNode"],
    "evidence-source": ["evidence source", "plan", "planning", "EvidenceSource"],
    "field-table": ["field table", "plan", "planning", "FieldTable"],
    "wrapper-node": ["wrapper node", "plan", "planning", "Plan::Indexed, Plan::Deleted"],
    "driver": ["driver", "plan", "execution", "Scan, SortedProbe, Probe, Merge"],
    "order-mode": ["order mode", "plan", "execution", "OrderMode"],
    "scout": ["scout", "plan", "planning", "Scout"],
    "lease": ["lease", "plan", "planning", "Lease"],
    "falsify": ["falsify", "plan", "planning", "StatsRewriteRule::falsify"],
    "satisfy": ["satisfy", "plan", "planning", "StatsRewriteRule::satisfy"],
    "exact-statistic": ["exact statistic", "plan", "planning", "Precision::Exact"],
    "conjunct-satisfaction": ["conjunct satisfaction", "plan", "planning", "ConjunctSatisfaction"],
    "roi-gate": ["Tier-1 ROI gate", "plan", "planning"],
    "runtime-filter": ["runtime filter", "plan", "planning", "DynamicFilter"],
    "dynamic-filter-expr": ["DynamicFilterPhysicalExpr", "plan", "engines", "DynamicFilterPhysicalExpr"],
    "zero-io-aggregate": ["zero-I/O aggregate", "plan", "planning", "AggregateFnRef"],
    "aggregate-pushdown": ["aggregate pushdown", "plan", "planning", "Emit::Aggregate"],
    "top-k": ["top-K", "plan", "planning", "TopKZoneOrderRule"],
    "cutoff": ["cutoff", "plan", "planning"],
    "row-set": ["row set", "plan", "planning", "RowSet"],
    "elementary-interval": ["elementary interval", "plan", "planning"],
    "ragged-bounds": ["ragged bounds", "plan", "planning", "ZoneBounds::Ragged"],

    // ch3 execution.html
    "morsel": ["morsel", "execution", "execution", "Plan::Concat"],
    "worker": ["worker", "execution", "execution", "Worker"],
    "frontier": ["frontier", "execution", "execution", "Frontier"],
    "work-stealing": ["work stealing", "execution", "execution", "Frontier::steal_run"],
    "cursor": ["cursor", "execution", "execution", "Cursor"],
    "lease-phase": ["lease phase", "execution", "execution", "LeasePhase"],
    "late-materialization": ["late materialization", "execution", "execution", "Worker::advance_filter_step"],
    "selection-mask": ["selection mask", "execution", "execution", "Mask"],
    "conjunct-ordering": ["adaptive conjunct ordering", "execution", "execution", "ConjunctEwmaTable"],
    "column-cache": ["column cache", "execution", "execution", "ColumnCache"],
    "dict-pushdown": ["dictionary pushdown", "execution", "execution", "LeasePhase::DictValues"],
    "order-buffer": ["order buffer", "execution", "execution", "OrderBuffer"],
    "flight": ["flight (deduplicated read)", "execution", "execution", "DemandEntry"],
    "offsets": ["offsets", "execution", "storage", "ListArray"],
    "rep-def-levels": ["repetition and definition levels", "execution", "storage", "ShreddedPack"],

    // ch4 io.html
    "sans-io": ["sans-IO", "io", "io"],
    "progress": ["progress", "io", "execution", "Progress"],
    "blocked": ["blocked (waiter)", "io", "execution", "Progress::Blocked"],
    "io-intent": ["I/O intent", "io", "io", "IoIntent"],
    "announce": ["announce", "io", "io", "IoIntent::Announce"],
    "physical-read": ["physical read", "io", "io", "PhysicalRead"],
    "coalescing": ["coalescing", "io", "io", "form_coalesced_range"],
    "gap": ["gap", "io", "io", "CoalesceConfig::distance"],
    "in-flight-budget": ["in-flight budget", "io", "io", "IoLimits"],
    "pioneer": ["pioneer priority", "io", "io", "Priority::Pioneer"],
    "scope": ["scope", "io", "io", "IoScope"],
    "prefetch-gate": ["prefetch gate", "io", "io", "SegmentBudget"],
    "detach": ["detach", "io", "io", "DemandEntry"],
    "pinned-tier": ["pinned tier", "io", "io", "S3FifoCache"],
    "s3-fifo": ["S3-FIFO", "io", "io", "S3FifoCache"],
    "io-pump": ["I/O pump", "io", "io", "SharedIoPump"],
    "host-driver": ["host driver", "io", "io", "HostIoDriver"],
    "memory-placement": ["memory placement", "io", "io", "MemoryPlacement"],

    // ch5 patterns.html
    "point-lookup": ["point lookup", "patterns", "execution", "Probe"],
    "wave": ["wave", "patterns", "execution", "WaveExecState"],
    "sorted-probe": ["sorted probe", "patterns", "execution", "SortedProbe"],
    "semi-join": ["semi-join", "patterns", "engines", "MatchMode::Include"],
    "anti-join": ["anti-join", "patterns", "engines", "MatchMode::Exclude"],
    "gallop": ["gallop", "patterns", "execution", "ZoneGallop"],
    "k-way-merge": ["K-way merge", "patterns", "execution", "Merge"],
    "loser-tree": ["loser tree", "patterns", "execution", "LoserTree"],
    "passthrough-zone": ["passthrough zone", "patterns", "execution", "check_passthrough_zone"],
    "merge-policy": ["merge policy", "patterns", "execution", "MergePolicy"],
    "positional-delete": ["positional delete", "patterns", "storage", "DeleteSource"],
    "deletion-vector": ["deletion vector", "patterns", "storage", "RowSet::Roaring"],
    "split": ["split", "patterns", "planning", "Splitter"],

    // ch6 evidence.html
    "geomean": ["geometric mean", "evidence", "method"],
    "range-request": ["range request", "evidence", "method", "get_ranges"],
    "nvme": ["NVMe", "evidence", "method"]
  };

  var CHAPTER_HREF = {
    why: "why.html", plan: "plan.html", execution: "execution.html",
    io: "io.html", patterns: "patterns.html", evidence: "evidence.html", index: "index.html"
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
          console.warn("[glossary] unknown slug \"" + slug + "\" from " + chapter + ".js");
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
})();

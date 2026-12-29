// Chapter definitions populate the glossary registry before the shell renders it.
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

  // slug: [term, owning chapter, group]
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
    "get": ["GET", "why", "io"],
    "ttfb": ["time to first byte (TTFB)", "why", "io"],
    "request": ["scan query", "why", "planning"],
    "batch": ["batch", "why", "execution"],
    "scan-engine": ["scan engine", "why", "engines"],
    "query-engine": ["query engine", "why", "engines"],
    "residual": ["residual", "why", "planning"],
    // ch2 interface.html (plan, cell, codec, refinement, domain, emit, host-adapter)
    "plan": ["plan", "interface", "planning"],
    "lowering": ["lowering", "interface", "planning"],
    "cell": ["cell", "interface", "planning"],
    "leaf": ["leaf", "interface", "planning"],
    "codec": ["codec", "interface", "storage"],
    "refinement": ["refinement", "interface", "planning"],
    "domain": ["row domain", "interface", "storage"],
    "conjunct": ["conjunct", "interface", "planning"],
    "emit": ["emit", "interface", "planning"],
    "run": ["execution run", "interface", "execution"],
    "host-adapter": ["host adapter", "interface", "engines"],
    // ch5 vortex.html
    "array": ["array", "vortex", "storage"],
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
    "vector": ["vector", "vortex", "engines"],
    "lowerer": ["format reader", "vortex", "planning"],
    // ch6 plan.html
    "evidence": ["evidence", "plan", "planning"],
    "lattice": ["evidence lattice", "plan", "planning"],
    "coverage": ["coverage", "plan", "planning"],
    "proof": ["proof", "plan", "planning"],
    "falsify": ["falsify", "plan", "planning"],
    "satisfy": ["satisfy", "plan", "planning"],
    "exact-statistic": ["exact statistic", "plan", "planning"],
    "advice": ["advice", "plan", "planning"],
    "runtime-filter": ["dynamic filter", "plan", "planning"],
    "zero-io-aggregate": ["zero-I/O aggregate", "plan", "planning"],
    "aggregate-pushdown": ["aggregate pushdown", "plan", "planning"],
    "top-k": ["Top-N", "plan", "planning"],
    "cutoff": ["cutoff", "plan", "planning"],
    "row-set": ["row set", "plan", "planning"],
    // ch7/ch9/ch10/ch13/ch17 execution.html
    "stretch": ["stretch", "execution", "execution"],
    "slot": ["slot", "execution", "execution"],
    "cursor": ["cursor", "execution", "execution"],
    "worker": ["worker", "execution", "execution"],
    "work-stealing": ["range splitting", "execution", "execution"],
    "late-materialization": ["late materialization", "execution", "execution"],
    "selection-mask": ["selection mask", "execution", "execution"],
    "conjunct-ordering": ["conjunct order", "execution", "execution"],
    "run-ahead": ["speculative window", "execution", "execution"],
    // ch14/ch15/ch16 io.html
    "pull-read": ["pull read", "io", "io"],
    "flight": ["flight", "io", "io"],
    "physical-read": ["physical read", "io", "io"],
    "coalescing": ["coalescing", "io", "io"],
    "gap": ["gap", "io", "io"],
    "link": ["link model", "io", "io"],
    "bdp": ["round-trip bytes", "io", "io"],
    "bank": ["memory bank", "io", "io"],
    "store": ["value store", "io", "io"],
    // ch8 patterns.html
    "gather": ["gather", "patterns", "execution"],
    "positional-delete": ["position delete", "patterns", "storage"],
    "deletion-vector": ["deletion vector", "patterns", "storage"],
    // ch22 evidence.html
    "geomean": ["geometric mean", "evidence", "method"]
  };

  var CHAPTER_HREF = {
    why: "why.html", vortex: "vortex.html", interface: "interface.html", plan: "plan.html",
    execution: "execution.html", io: "io.html", patterns: "patterns.html", evidence: "evidence.html",
    glossary: "glossary.html", index: "index.html"
  };

  var G = {};
  Object.keys(SEED).forEach(function (slug) {
    var s = SEED[slug];
    G[slug] = { term: s[0], chapter: s[1], group: s[2], def: "", where: CHAPTER_HREF[s[1]] || "" };
  });

  Object.defineProperty(G, "groups", { value: GROUPS, enumerable: false });
  Object.defineProperty(G, "define", {
    enumerable: false,
    value: function define(chapter, entries) {
      Object.keys(entries || {}).forEach(function (slug) {
        var add = entries[slug] || {};
        var cur = G[slug];
        if (!cur) {
          console.warn("[glossary] unknown slug \"" + slug + "\" from " + chapter + ".js.");
          cur = G[slug] = { term: slug, chapter: chapter, group: "planning", def: "", where: CHAPTER_HREF[chapter] || "", code: "" };
        } else if (cur.chapter !== chapter) {
          console.warn("[glossary] slug \"" + slug + "\" is owned by " + cur.chapter + ", defined by " + chapter + ".");
        }
        ["term", "def", "where", "code", "group"].forEach(function (k) { if (add[k] !== undefined) cur[k] = add[k]; });
      });
    }
  });

  window.SCANDAL_GLOSSARY = G;

})();

// Glossary registry for The ScanDAL Explainer explainer. Global: window.SCANDAL_GLOSSARY.
//
// This file seeds every frozen slug as a stub { term, chapter, group, def: "", where }.
// Each chapter fills its own slugs in glossary/<chapter>.js:
//
//   SCANDAL_GLOSSARY.define("plan", {
//     falsify: { def: "A statistic proves no row in a zone can match a conjunct, so the zone is skipped.",
//                where: "plan.html#falsify" }
//   });
//
// Fields: term (display name; the words the chapters link), def (at most 40 words, plain text), where
// (chapter.html#section where it is defined), group (glossary section). A slug no chapter links is retired.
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
    "request": ["scan request", "why", "planning"],
    "batch": ["batch", "why", "execution"],
    "scan-engine": ["scan engine", "why", "engines"],
    "query-engine": ["query engine", "why", "engines"],
    // ch2 vortex.html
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
    "lowerer": ["lowerer", "vortex", "planning"],
    // ch3 interface.html
    "conjunct": ["conjunct", "interface", "planning"],
    "plan": ["plan", "interface", "planning"],
    "lowering": ["lowering", "interface", "planning"],
    "leaf": ["leaf", "interface", "planning"],
    "emit": ["emit", "interface", "planning"],
    "compute-work": ["CPU work", "interface", "execution"],
    "wrapper-node": ["wrapper node", "interface", "planning"],
    "blocked": ["blocked", "interface", "execution"],
    "host-adapter": ["host adapter", "interface", "engines"],
    // ch4 plan.html
    "lease": ["lease", "execution", "execution"],
    "falsify": ["falsify", "plan", "planning"],
    "satisfy": ["satisfy", "plan", "planning"],
    "exact-statistic": ["exact statistic", "plan", "planning"],
    "runtime-filter": ["runtime filter", "plan", "planning"],
    "zero-io-aggregate": ["zero-I/O aggregate", "plan", "planning"],
    "aggregate-pushdown": ["aggregate pushdown", "plan", "planning"],
    "top-k": ["top-K", "plan", "planning"],
    "cutoff": ["cutoff", "plan", "planning"],
    "row-set": ["row set", "plan", "planning"],
    // ch5 execution.html
    "morsel": ["morsel", "execution", "execution"],
    "worker": ["worker", "execution", "execution"],
    "frontier": ["frontier", "execution", "execution"],
    "work-stealing": ["work stealing", "execution", "execution"],
    "late-materialization": ["late materialization", "execution", "execution"],
    "selection-mask": ["selection mask", "execution", "execution"],
    "conjunct-ordering": ["learned conjunct order", "execution", "execution"],
    "run-ahead": ["run-ahead window", "execution", "execution"],
    // ch6 io.html
    "io-intent": ["I/O intent", "io", "io"],
    "announce": ["announce", "io", "io"],
    "physical-read": ["physical read", "io", "io"],
    "coalescing": ["coalescing", "io", "io"],
    "gap": ["gap", "io", "io"],
    "in-flight-budget": ["in-flight limit", "io", "io"],
    "bdp": ["bandwidth-delay product", "io", "io"],
    "amplification-guard": ["read-amplification guard", "io", "io"],
    "gap-slab": ["gap slab", "io", "io"],
    // ch7 patterns.html
    "sorted-probe": ["sorted probe", "patterns", "execution"],
    "semi-join": ["semi-join", "patterns", "engines"],
    "anti-join": ["anti-join", "patterns", "engines"],
    "gallop": ["gallop", "patterns", "execution"],
    "k-way-merge": ["K-way merge", "patterns", "execution"],
    "passthrough-zone": ["passthrough zone", "patterns", "execution"],
    "merge-policy": ["merge policy", "patterns", "execution"],
    "positional-delete": ["positional delete", "patterns", "storage"],
    "deletion-vector": ["deletion vector", "patterns", "storage"],
    // ch8 caching.html
    "fragment": ["fragment", "caching", "storage"],
    "version-token": ["version token", "caching", "storage"],
    "cache-key": ["cache key", "caching", "planning"],
    "predicate-bitmap": ["predicate bitmap", "caching", "execution"],
    "aggregate-partial": ["aggregate partial", "caching", "execution"],
    "semantics-epoch": ["semantics epoch", "caching", "planning"],
    "admission-policy": ["admission policy", "caching", "io"],
    "cache-tier": ["cache tier", "caching", "io"],
    "promotion": ["promotion", "caching", "io"],
    // ch9 evidence.html
    "geomean": ["geometric mean", "evidence", "method"],
      };

  var CHAPTER_HREF = {
    why: "why.html", vortex: "vortex.html", interface: "interface.html", plan: "plan.html",
    execution: "execution.html", io: "io.html", patterns: "patterns.html", caching: "caching.html", evidence: "evidence.html",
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

})();

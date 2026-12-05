// Glossary entries owned by plan.html. Only the plan chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("plan", {
  "scout": { def: "A unit of planning work: a plan node and a row range nobody has examined yet. A scan worker expands a scout by testing statistics; what survives becomes leases or smaller scouts.",
    where: "plan.html#expand", code: "Scout" },
  "lease": { def: "A claimed row range: one worker's exclusive unit of decode work, made of a plan node and the rows still live in it. A lease is created when a scout expands.",
    where: "plan.html#expand", code: "Lease" },
  "falsify": { def: "To prove from statistics that no row of a zone can pass a conjunct, so the zone is dropped unread. A falsify test may fail to prove; it must never prove wrongly.",
    where: "plan.html#falsify", code: "FalsifyExpr" },
  "satisfy": { def: "To prove from statistics that every row of a zone passes a conjunct, so the conjunct is not evaluated there. It needs exact statistics and known null counts.",
    where: "plan.html#satisfy", code: "SatisfyExpr" },
  "exact-statistic": { def: "A statistic that is the true value for its zone, not a bound that was truncated or widened. An exact minimum of 5 means some row holds 5. Proving rows in requires exactness; proving rows out does not.",
    where: "plan.html#exact", code: "ZoneStats::is_exact" },
  "satisfy-mask": { def: "A 64-bit word carried with each unit of scan work, one bit per conjunct. A set bit means statistics proved that conjunct for every row in the unit, so the worker skips it.",
    where: "plan.html#mask", code: "satisfied_mask: u64" },
  "runtime-filter": { def: "A filter the query engine learns while running, such as a hash join's key range or a top-K threshold. It reaches the scan through a shared, versioned object, only ever narrows, and is tested against zones not yet read.",
    where: "plan.html#runtime", code: "host::DynamicFilter" },
  "zero-io-aggregate": { def: "An aggregate answered from statistics with no data read: a count from exact row counts, a minimum or maximum from exact bounds. Valid only where no filter can exclude a row.",
    where: "plan.html#stats-answers", code: "Summary" },
  "aggregate-pushdown": { def: "Computing an aggregate below the query engine. A ladder of four rungs: from statistics, from a small child of the layout, on encoded data, or after decoding. Only the first and last are built.",
    where: "plan.html#agg-ladder", code: "" },
  "top-k": { def: "A query that sorts and keeps the first k rows. The sort publishes its threshold as a runtime filter that rules out zones not yet read; an opt-in rule also reads zones best-first so the threshold tightens early.",
    where: "plan.html#topk", code: "TopKZoneOrderRule" },
  "cutoff": { def: "The k-th best value a top-K sort currently holds. Published as a runtime-filter bound, it rules out every zone whose best value cannot beat it, and it only tightens as rows arrive.",
    where: "plan.html#topk", code: "" },
  "row-set": { def: "A set of row positions inside a range, held in one of six forms chosen by size: empty, one range, runs, a bitmap, a roaring bitmap or sorted indices. Pruning, deletes and selections produce and consume row sets.",
    where: "plan.html#rowset", code: "RowSet" }
});

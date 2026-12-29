SCANDAL_GLOSSARY.define("plan", {
  "evidence": { def: "Any fact a format attaches to a Plan node—zones, membership exclusions, sort order, dictionaries or snapshot indexes—that narrows what values can occur.", where: "plan.html#three-states", code: "plan::Evidence" },
  "lattice": { def: "The single per-field, per-run value domain (bounds, null/NaN flags, dictionaries) into which all evidence meets in any order, monotonically narrowing what remains possible.", where: "plan.html#lattice", code: "condition::Facts" },
  "coverage": { def: "The physical row positions a fact or index answer describes. Deletes or parent nulls can narrow live rows without changing physical coordinates.", where: "plan.html#scope", code: "Candidates::coverage" },
  "proof": { def: "A sound conclusion from the evidence lattice: either no row can match (reject) or every row must match (accept).", where: "plan.html#three-states", code: "condition::Conclusion" },
  "falsify": { def: "Prove from the lattice that no row in a run can satisfy a condition, allowing those rows to be dropped unread.", where: "plan.html#falsify-rules", code: "Conclusion::reject" },
  "satisfy": { def: "Prove from the lattice that every row in a run satisfies a condition, allowing that exact test to be skipped.", where: "plan.html#falsify-rules", code: "Conclusion::accept" },
  "exact-statistic": { def: "A bound marked min_exact or max_exact (or an exact sum without overflow or rounding) that certifies attainment, enabling metadata-answered aggregates.", where: "plan.html#agg-ladder", code: "Zone::min_exact" },
  "advice": { def: "A monotone, infallible dynamic condition passed via Wanted::Candidates. ScanDAL may use it to skip rows, while the host remains responsible for exact filtering and limits.", where: "contract.html#dynamic", code: "condition::Advice" },
  "runtime-filter": { def: "An advisory filter published during execution (such as a join key range or Top-N cutoff) whose Generation advances monotonically as bounds tighten.", where: "plan.html#runtime", code: "condition::Generation" },
  "zero-io-aggregate": { def: "An aggregate answered directly from ZoneTable statistics or Plan::count without reading column data pages.", where: "plan.html#agg-ladder", code: "Query::metadata_partial" },
  "aggregate-pushdown": { def: "Evaluating aggregates inside ScanDAL by combining exact zone answers, attained integer extrema and per-seat partial accumulators.", where: "plan.html#agg-ladder", code: "Emit::Aggregate" },
  "top-k": { def: "Finding the best N rows under an ORDER BY key by visiting promising zones first, tightening the cutoff and deferring payload reads until winners settle.", where: "plan.html#topk", code: "Wanted::TopN" },
  "cutoff": { def: "The worst score among N eligible winners found so far. Once set, zones whose bounds fall strictly below it can be skipped.", where: "plan.html#topk", code: "" },
  "row-set": { def: "A compact set of physical row positions stored as runs or bitmaps.", where: "plan.html#satisfy", code: "RowSet" }
});

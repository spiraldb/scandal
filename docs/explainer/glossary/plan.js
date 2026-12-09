// Glossary entries owned by plan.html. Only the plan chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("plan", {
  "scout": { def: "A unit of planning work: a plan node and a row range nobody has examined yet. A worker expands a scout by testing zone statistics; what survives becomes leases or smaller scouts.",
    where: "execution.html#morsels", code: "Scout" },
  "lease": { def: "A claimed row range: one worker's exclusive unit of decode work, made of a plan node, the rows still live in it and each conjunct's proved-in rows.",
    where: "execution.html#morsels", code: "Lease" },
  "falsify": { def: "To prove from statistics that no row of a zone can pass a conjunct, so the zone is dropped unread. One valid bound is enough. A falsify proof may fail to prove; it must never prove wrongly.",
    where: "plan.html#three-states", code: "EvidenceEvaluator::compile_falsify" },
  "satisfy": { def: "To prove from statistics that every row of a zone passes a conjunct: bounds containment plus null and NaN counts known to be zero. The conjunct is then skipped on those rows.",
    where: "plan.html#three-states", code: "EvidenceEvaluator::compile_satisfy" },
  "exact-statistic": { def: "A statistic that is the true value for its zone, not a truncated or widened bound. Proofs need only valid bounds; proving rows in also needs null and NaN counts known to be zero.",
    where: "plan.html#falsify-rules", code: "LowerBound::is_exact" },
  "satisfy-mask": { def: "Retired. The 64-bit proof mask of earlier versions was replaced by per-conjunct satisfaction: None, All, or a row set of proved rows.",
    where: "plan.html#satisfy", code: "ConjunctSatisfaction" },
  "runtime-filter": { def: "A filter the engine learns while running, such as a hash join's keys or a top-K cutoff. It enters the scan as an ordinary conjunct with a generation; each new generation re-prunes work not yet read.",
    where: "plan.html#runtime", code: "DynamicExpressionSource" },
  "zero-io-aggregate": { def: "An aggregate answered from zone statistics with no data read: counts, minima and maxima of zones on which every conjunct is proved in, or of a table with no filter.",
    where: "plan.html#agg-ladder", code: "AggRequest::try_satisfy_from_zone_stats" },
  "aggregate-pushdown": { def: "Computing an aggregate below the query engine. A ladder: from zone statistics where the filter is proved in, from a small child of the layout such as a dictionary's values, on encoded data, or after decoding.",
    where: "plan.html#agg-ladder", code: "Emit::Aggregate" },
  "top-k": { def: "A query that sorts and keeps the first k rows. Its cutoff is published as a runtime filter that drops zones not yet read; reading zones best first makes the cutoff tighten early.",
    where: "plan.html#topk", code: "TopKZoneOrderRule" },
  "cutoff": { def: "The k-th best value a top-K sort currently holds. Published as a runtime filter, it rules out every zone whose best value cannot beat it, and it only tightens as rows arrive.",
    where: "plan.html#topk", code: "" },
  "row-set": { def: "A set of row positions, held as empty, one range, runs, a bitmap, a roaring bitmap or sorted indices. Live rows, deletes and each conjunct's proved-in rows are row sets.",
    where: "plan.html#satisfy", code: "RowSet" }
});

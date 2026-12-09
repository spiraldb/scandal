// Glossary entries owned by plan.html. Only the plan chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("plan", {
  "falsify": { def: "To prove from statistics that no row of a zone can pass a conjunct, so the zone is dropped unread. One valid bound is enough. A falsify proof may fail to prove; it must never prove wrongly.",
    where: "plan.html#falsify-rules", code: "EvidenceEvaluator::compile_falsify" },
  "satisfy": { def: "To prove from statistics that every row of a zone passes a conjunct: bounds containment plus null and NaN counts known to be zero. The conjunct is then skipped on those rows.",
    where: "plan.html#falsify-rules", code: "EvidenceEvaluator::compile_satisfy" },
  "exact-statistic": { def: "A statistic that is the true value for its zone, not a truncated or widened bound. Pruning needs only valid bounds; answering an aggregate from a zone's summary needs exact ones.",
    where: "plan.html#agg-ladder", code: "LowerBound::is_exact" },
  "runtime-filter": { def: "A filter the engine learns while running, such as a hash join's keys or a top-K cutoff. The scan re-checks zones it has not read each time the filter tightens.",
    where: "plan.html#runtime", code: "DynamicExpressionSource" },
  "zero-io-aggregate": { def: "An aggregate answered from zone statistics with no data read: counts, minima and maxima of zones on which every conjunct is proved in, or of a table with no filter.",
    where: "plan.html#agg-ladder", code: "AggRequest::try_satisfy_from_zone_stats" },
  "aggregate-pushdown": { def: "Computing an aggregate below the query engine, here from zone statistics where the filter is proved in.",
    where: "plan.html#agg-ladder", code: "Emit::Aggregate" },
  "top-k": { def: "A query that sorts and keeps the first k rows. Its cutoff is published as a runtime filter that drops zones not yet read; reading zones best first makes the cutoff tighten early.",
    where: "plan.html#topk", code: "TopKZoneOrderRule" },
  "cutoff": { def: "The k-th best value a top-K sort currently holds. Published as a runtime filter, it rules out every zone whose best value cannot beat it, and it only tightens as rows arrive.",
    where: "plan.html#topk", code: "" },
  "row-set": { def: "A set of row positions. Live rows, deletes and each conjunct's proved-in rows are row sets.",
    where: "plan.html#satisfy", code: "RowSet" }
});

// Glossary entries owned by evidence.html. Only the evidence chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("evidence", {
  "geomean": { def: "Geometric mean: the n-th root of the product of n values. Over per-query times or ratios it weights every query by relative change, so a few long queries do not dominate as they do in a total.", where: "evidence.html#geomean", code: "" },
  "range-request": { def: "One byte range of an object that a reader wants. Ranges are merged before the store sees them, by object_store at a 1 MiB gap for baselines and by the scheduler for ScanDAL. One merged request is one GET.", where: "evidence.html#counting", code: "get_ranges" }
});

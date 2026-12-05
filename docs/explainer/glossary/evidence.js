// Glossary entries owned by evidence.html. Only the evidence chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("evidence", {
  "geomean": { def: "Geometric mean: the n-th root of the product of n values. Over per-query times or ratios it weights every query by relative change, so a few long queries do not dominate as they do in a total.", where: "evidence.html#geomean", code: "" },
  "range-request": { def: "One byte range of an object, as the benchmark simulator counts it: a call carrying several ranges counts as that many GETs but pays one first-byte wait. A real S3 client merges nearby ranges and sends fewer HTTP requests.", where: "evidence.html#counting", code: "get_ranges" }
});

SCANDAL_GLOSSARY.define("patterns", {
  "gather": { def: "Random-access fetching of arbitrary batches of physical row positions, sharing reads, decoded blocks and deletes across announced batches while preserving repeats and reporting holes.", where: "patterns.html#gather", code: "gather::Gather" },
  "positional-delete": { def: "A row removal identified by file and physical row position, modeled as a Bool ColumnPlan in Plan::deletes without renumbering addresses.", where: "patterns.html#deletes", code: "Plan::deletes" },
  "deletion-vector": { def: "A compact bitmap (such as an Iceberg v3 Puffin vector or Lance Roaring bitmap) wrapped as a delete ColumnPlan with exact delete-count evidence.", where: "patterns.html#deletes", code: "Plan::deleting" }
});

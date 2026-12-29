SCANDAL_GLOSSARY.define("interface", {
  "plan": { def: "An immutable, reusable tree describing a file or table (Plan) or a column (ColumnPlan). Formats build plans declaratively without scheduling I/O.", where: "interface.html#plan", code: "plan::Plan" },
  "lowering": { def: "Translating a format’s metadata and storage structures into a declarative Plan tree with Cells, Codecs and Evidence.", where: "interface.html#plan", code: "" },
  "cell": { def: "A pure, synchronous parse recipe over byte Spans and other Cells. It returns Step::Ready(value, weight) or asks for more inputs with Step::More.", where: "interface.html#cells", code: "plan::Cell" },
  "leaf": { def: "The smallest readable column unit, pairing declared byte inputs with a Codec that opens once and decodes selected rows.", where: "interface.html#traits", code: "plan::Leaf" },
  "codec": { def: "A synchronous decoder that opens a leaf’s bytes once, reports legal split cuts (Anywhere or Whole) and optional block ends, and decodes selected lanes across a Run.", where: "interface.html#traits", code: "plan::Codec" },
  "refinement": { def: "An optional finer-grained Plan attached to a coarse node via Plan::with_refine. ScanDAL fetches it only when its cost in time beats reading the coarse chunk.", where: "interface.html#refine", code: "Plan::with_refine" },
  "domain": { def: "The coordinate system for a row position. Table rows, dictionary entries and list elements live in separate domains.", where: "domains.html#domains", code: "" },
  "conjunct": { def: "One term of an AND filter, tracked with its own inputs, error guards and observed cost.", where: "contract.html#request", code: "condition::Condition" },
  "emit": { def: "What the scan outputs for surviving rows: projected expressions, UNNEST rows or partial aggregate states.", where: "contract.html#request", code: "Emit::{Project, Unnest, Aggregate}" },
  "run": { def: "One Scan execution over an immutable Plan, with its own workers, link measurements, memory charges and cancellation state.", where: "hosts.html#pull", code: "scan::Scan" },
  "host-adapter": { def: "The host bridge that loads footers, lowers expressions, supplies workers and storage reads, and exports batches without holding scan pricing or strategy.", where: "engine.html#embed", code: "" }
});

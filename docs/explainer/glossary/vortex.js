SCANDAL_GLOSSARY.define("vortex", {
  "array": { def: "Vortex’s in-memory column: a tree of encodings whose leaves are buffers. It can be sliced, filtered and evaluated without decoding to a flat buffer first.", where: "vortex.html#arrays", code: "ArrayRef" },
  "encoding": { def: "One way of representing values in a Vortex array, such as dictionary, run-end or bit-packing. Encodings nest into trees.", where: "vortex.html#arrays", code: "" },
  "canonical": { def: "The decoded form of a Vortex array for its logical type: flat buffers for primitives and string views for text, shareable with Arrow without copying.", where: "vortex.html#arrays", code: "Canonical" },
  "dictionary": { def: "A column represented as integer codes addressing an entry table, exposed directly as Shape::Dict so predicates test entries before touching codes.", where: "vortex.html#arrays", code: "Shape::Dict" },
  "run-end": { def: "An encoding storing each run of equal values once with the row at which the run ends.", where: "vortex.html#arrays", code: "" },
  "for": { def: "Frame of reference: subtracting a base value from every integer so the offsets pack into fewer bits.", where: "vortex.html#arrays", code: "" },
  "bit-packing": { def: "Packing a block of integers into the minimum bit width needed for their range.", where: "vortex.html#arrays", code: "" },
  "alp": { def: "Adaptive lossless floating point: encoding decimal-like floats as scaled integers plus small patches for exceptions.", where: "vortex.html#arrays", code: "" },
  "fsst": { def: "Fast static symbol table: compressing strings with a shared symbol table while allowing independent per-string decoding.", where: "vortex.html#arrays", code: "" },
  "layout": { def: "The physical arrangement of segments, zones and encodings inside a Vortex file, lowered into a ScanDAL Plan.", where: "vortex.html#layouts", code: "" },
  "segment": { def: "An addressable byte region in a Vortex file. Multiple segments can coalesce into one physical read.", where: "vortex.html#layouts", code: "" },
  "zone-map": { def: "A table of per-zone bounds, null/NaN counts and optional sums exposed as Evidence::Zones.", where: "vortex.html#layouts", code: "ZoneTable" },
  "compressed-domain": { def: "Evaluating predicates or projections on encoded representations—such as dictionary entries or run ends—without expanding every row.", where: "vortex.html#dict", code: "" },
  "vector": { def: "A query engine’s native column representation: Arrow arrays in DataFusion or DuckDB vectors.", where: "engine.html#embed", code: "" },
  "lowerer": { def: "A FileFormat implementation that parses a file’s metadata in a Cell and returns a declarative Plan tree.", where: "vortex.html#layouts", code: "format::FileFormat" }
});

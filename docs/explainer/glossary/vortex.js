// Glossary entries owned by vortex.html. Only the vortex chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("vortex", {
  "array": { def: "Vortex's in-memory column: a tree of encodings whose leaves are buffers. It carries its own statistics and can be sliced, filtered and compared without decoding to a flat buffer first.", where: "vortex.html#arrays", code: "ArrayRef" },
  "encoding": { def: "One way of representing values in a Vortex array, such as dictionary, run-end or bit-packing. Encodings nest, so a column is a tree of them; each has its own compute kernels.", where: "vortex.html#arrays", code: "" },
  "canonical": { def: "The decoded form of a Vortex array for its logical type: one flat buffer per primitive column, string views for text. Canonical arrays can share their buffers with Arrow without a copy.", where: "vortex.html#arrays", code: "Canonical" },
  "dictionary": { def: "An encoding that stores each distinct value once and a small integer code per row. A predicate evaluated on the values decides every row; matching codes become a row mask.", where: "vortex.html#arrays", code: "DictArray" },
  "run-end": { def: "An encoding that stores each run of equal values once, with the row at which the run ends. Sorted or clustered columns shrink to a few runs.", where: "vortex.html#extensible", code: "" },
  "for": { def: "Frame of reference: an encoding that subtracts a reference value, usually the minimum, from every integer so the remainders fit in fewer bits.", where: "vortex.html#extensible", code: "" },
  "bit-packing": { def: "An encoding that stores integers in exactly as many bits as the largest value needs, packed in blocks of 1,024 values.", where: "vortex.html#arrays", code: "" },
  "alp": { def: "Adaptive lossless floating point: an encoding that turns decimal-like doubles into integers by a power of ten, keeping values that do not fit as patches.", where: "vortex.html#extensible", code: "" },
  "fsst": { def: "Fast static symbol table: a string encoding that replaces frequent substrings of up to eight bytes with one-byte codes and decodes each string independently.", where: "vortex.html#extensible", code: "" },
  "layout": { def: "How a Vortex file arranges a column's arrays into byte ranges: struct, chunked, flat, dictionary, zoned and others. Layouts nest; the scan engine lowers each into plan nodes.", where: "vortex.html#layouts", code: "LayoutRef" },
  "segment": { def: "A contiguous byte range in a Vortex file that holds one serialized array. It is the unit the scan engine fetches, coalesces and caches.", where: "vortex.html#layouts", code: "SegmentId" },
  "zone-map": { def: "A table of statistics, such as minimum, maximum and null count, for each fixed run of rows in a Vortex column. It is its own segment, so it is read before, and without, the data.", where: "vortex.html#layouts", code: "" },
  "compressed-domain": { def: "Running an operation on encoded data rather than decoded values: comparing dictionary values instead of rows, searching run ends, or comparing integers inside ALP and frame-of-reference arrays.", where: "vortex.html#compute", code: "" },
  "vector": { def: "A query engine's own in-memory column format: Arrow arrays in DataFusion, vectors in DuckDB and Velox. A host adapter converts Vortex arrays into it.", where: "interface.html#vectors", code: "" },
  "lowerer": { def: "Code that turns one Vortex layout into scan-engine plan nodes. Nine are registered by default; an unknown layout is an error, not a silent fallback.", where: "vortex.html#extensible", code: "VortexLayoutLowerer" }
});

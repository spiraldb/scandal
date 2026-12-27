# Joined25

* Mergefn on joined23. One decoder handles length-only pages. For ordinary
  projections DataFusion exports a page once and splits the Arrow batch
  inside the cooperative stream. Limits, candidates and Top-N keep bounded
  takes. DuckDB borrows the input across its vectors.
* Joined15 supplies the picker, proof purchases and samples, including
  dynamic join and ranking advice. Scalar map and data waves also use
  the link and per-piece CPU. Both hosts keep their file handles and
  time each submission. With a 100 us wait the two-key test buys the
  extra byte (0.33 ns) with its leading key. With zero wait it takes
  two trailing values for the two ties. Both give the same winner.
* Wave supplies the only cross-scan store. Bind-local versions still
  detect a replaced duplicate path. Publish each occurrence's pin when
  making its footer, even if a previous occurrence opened the path.
  The duplicate-file test went from one read to zero and kept both rows.
  The picker and the reader use the same registry for shared ranges.
  Kept joined23's FileOps, position bounds and map view conversion.

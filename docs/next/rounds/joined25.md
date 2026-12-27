# Joined25

* Mergefn on joined23. One decoder handles length-only pages. For ordinary
  projections DataFusion exports a page once and splits the Arrow batch
  inside the cooperative stream. Limits, candidates and Top-N keep bounded
  takes. DuckDB borrows the input across its vectors.

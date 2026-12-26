# One worker on Parquet

## Prediction before measuring

I expect the same decompressor and physical code decoders at equal page
coverage, and one LIKE on the entries per dictionary on lineitem. I suspect
the cost between decoding and using codes, especially validation or expansion
of a grouped argument, exceeds the difference in the kernels themselves.
I expect three partial rows per full mixed group, fewer where the flags
are constant. I expect hits to spend proportionally more in string matching,
and the sorted half filter to spend almost nothing in the actual comparison.
I expect planning to exceed 60,000 instructions per group on both dictionary
queries. I will compare inclusive calls under a zero-clock scan, excluding
file setup and the result oracle, before deciding which work to delete.

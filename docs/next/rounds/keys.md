# Ordered lookup

The list constructor tests integer contiguity and sorts, then membership
extraction and every zone used to rebuild scalar vectors. DataFusion sends
literal lists and snapshots live join filters per generation. DuckDB sends
IN and NOT IN expressions, IN table filters and dynamic comparisons.

The scan prepares ordered non-null keys per condition snapshot and keeps
each conjunct's proof over the tables seen. An index clause is materialized
only on demand. Both adapters now sort integer literals while packed.
The 3,000-case condition oracle passed with large lists and all four float modes.

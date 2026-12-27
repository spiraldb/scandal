# DuckDB grouped merge experiment

Base a6d0b9c92. The historical C32 plans in tpjob/prior show a
column-selection projection even in DuckDB. The old Scandal plan casts
counts to HUGEINT and prints sum, so the claimed four narrow states
cannot be inferred from that plan. The new base can bound a pinned
directory by its address space (100 files × 2^40 rows), enough for
SMALLINT sums. DuckDB's aggregate state layout helper wires primitive
and named struct export. The binary scatter helper lacks a clustered
path, so the experiment supplies one.

# Vortex file statistics

The scan verifies the statistics table once and keeps its immutable
slice. The schema and layout use upstream's verified lazy children.
Positional statistics are indexed directly. For nested aggregates a
postorder walk indexes the length prefixes without decoding the values.
A field's order is requested only for a condition on that field.
A short initial tail requires rereading the postscript after assembly.

DuckDB Vortex, eight workers, 100 files. Counts are query malloc calls
and decimal MB before → after. The eager reader decoded 10,500 field
statistics per query. CPU is relative to current Scandal, three pairs
per query with ab.py -w 8. All five answer hashes matched.

| Query | Stats decoded | Field layouts | Allocations | MB | CPU |
|---|---:|---:|---:|---:|---:|
| C0 | 0 | 0 | 144525 → 69956 | 27.3 → 9.9 | 0.908 |
| C6 | 100 | 100 | 167677 → 93775 | 30.4 → 13.2 | 0.933 |
| C42 | 403 | 15 | 174129 → 101763 | 53.8 → 38.4 | 0.776 |
| C36 | 500 | 15 | 196381 → 130234 | 225.6 → 211.2 | 0.885 |
| T9 | | | | | 0.878 |

In a C6 stack trace, 2,134 of 3,223 writable mprotect calls with
glibc heap growth frames came through aggregates_from_array_stats.
Sampled allocations there clustered at 96 and 104 bytes for function
bindings and 768 bytes for aggregate vectors. Separate traces without
stack collection counted 3,246 → 322 writable 4 KiB mprotect calls.

The differential fixture compares field values and precision with
Footer::deserializer across a skipped nested struct in both encodings.
The scan generator passed 2,000 files with four queries each.

# Opening 100 ClickBench files

CPU divided by current Scandal, eight DuckDB workers, fresh processes.
In the opening benchmark directory, `python3 -B bench done ab C6 C42`
runs three pairs with `ab.py -w 8`. C42 Vortex pools those pairs (1.103)
with six more (0.987). C0, C37 and C41 ran once per arm.

| Format | C6 | C42 | C0 | C37 | C41 |
|---|---:|---:|---:|---:|---:|
| Vortex | 1.243 | 1.008 | 1.237 | 1.010 | 0.806 |
| Parquet | 0.947 | 0.873 | 0.812 | 0.851 | 0.875 |

Thousands of malloc calls / decimal MB inside the query, excluding startup
(166 thread starts before it, zero during).

| Query | joined31 | opening | current |
|---|---:|---:|---:|
| C6 Vortex | 190 / 39.8 | 169 / 37.6 | 155 / 29.6 |
| C6 Parquet | 196 / 131.3 | 176 / 52.6 | 173 / 57.0 |
| C42 Vortex | 244 / 69.5 | 175 / 62.7 | 188 / 53.8 |
| C42 Parquet | 282 / 145.0 | 183 / 53.0 | 194 / 84.2 |

C6 summed elapsed ms in malloc/free were 49/8 vs 40/2 on Vortex,
36/12 vs 38/3 on Parquet. Instrumentation shifts those times.

Both arms parsed 100 footers including the bind file. The cursor built 101
Vortex root plans and stored 100 footers. Both Vortex readers deserialize
all field statistics. Inspecting stored order facts saves two function
bindings per field. Parquet has 105 leaves × 900 groups. Both eager readers
materialize 94,500 chunks. The compact reader walks their tags and builds
900 chunks for C6, zero for C0. Nested files and full metadata callers
keep eager decoding. C6 converted 100 zone tables per format. Current
made 202 field lookups or conversions.

C42's four predicate columns exclude 97 files before layout. Vortex built
15 field plans and 854 cells, Parquet 135 and 1,014, down from 500 and
2,039 or 4,500 and 10,035. Each converted 403 zone tables (3,627 Parquet
chunks). Current made 218 Vortex path lookups and 109 Parquet conversions.

C0 built no field plans, yet Vortex allocated 34.5 vs 28.4 MB. The store
needs a detached tail (~6.5 MB) because read buffers carry scan credit.
Current passes the read to the decoder. A C6 strace saw 153 vs 102 Vortex
file opens, 466 vs zero path statx calls and 1,193 vs 283 process-wide
futex wakes. Parquet had 217 vs 102 opens, 635 vs zero path checks and
978 vs 347 wakes. Discovery and reads can use different workers. The
snapshot checks and credit lifetime remain. These counts do not isolate
the full CPU gap.

DataFusion, one pair each (`python3 -B once done df C6 C42`), gave
0.777 and 0.709 on Vortex, 0.329 and 0.414 on Parquet. All 14 cursor
answers matched stored hashes. C36, C38 and C40 were outside this check.

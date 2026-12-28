# Iceberg scans

DataFusion SF1 lineitem, five partitions, optimized, cold binds. Every answer
matched current Scandal. Local process CPU in ms per query from two alternating
ab.py rounds. Remote columns count requests through the first row and windows
of 30 ms from the first request outside the previous window. CPU gaps can
separate windows too.

| Query | Current CPU | Next CPU | Current remote | Next remote |
|---|---:|---:|---:|---:|
| T1 | 1139 | 607 | 64 / 11 | 62 / 12 |
| Order 32 | 26.2 | 25.3 | 8 / 5 | 7 / 7 |

T1 issued JSON, list and manifest at 8, 48 and 80 ms, then two footer ranges
at 117 and 149. Five date tests left at 190. At 225 came their payloads
and two index ranges. From 271 to 439, 42 groups joined test and payload.
Parquet ranges totalled 52.33 MB against 52.76 MB for current Scandal.
Plain Parquet took 60 requests in 10 windows. The point still pays for a
split footer and a dependent payload.

A queue filled before any test results separated adjacent 190 kB and 879 kB
reads even on plain Parquet. The initial filtered window gives each worker
a stretch. After a test consistently leaves survivors, unused map offers
allow adjacent reads to join. Refinement still controls decoding.
The manifest row bound permits decimal aggregation over sparse addresses.
Resident footer proofs exclude groups before building column recipes.

V2 uses inherited data and file sequences and Parquet position deletes.
The Avro fixtures include a two-snapshot SQL table with schema changes.
Neither PyIceberg nor the DuckDB extension was installed. V1 and equality
deletes are unsupported. The 2,000 partition cases check both levels against
source predicates, including negative time, Unicode prefixes and NULLs.
Time bounds use UTC for instants. Bucket membership uses Iceberg Murmur3.

The scanner simulator and randomized snapshot comparison each passed 2,000
cases. A manifest with a single bucket or truncated key exposes zero reads
on a miss and two outstanding on a possible hit. A ten-file scan checks
the footer set for both equality and IN.

# Nested scans

All 180 executions agree by SHA-256 within each host, including across formats.
Eight workers, fresh processes one at a time, 33 s for the round. DuckDB
casts whole nested results to text for export. Its default Parquet writer
and Vortex COPY produce 525 MiB together. The shapes benchmark directory
holds generation SQL, queries in number order, plans and answers by hash.

- 500k ClickBench events have ten leaves, including nullable strings and
  repeated text under a second struct. DuckDB forwards the requested branches
  while retaining field ordinals. Region needs two scan columns including
  ancestor validity. DuckDB keeps the field aggregates above the scan.
  DataFusion pushes Q1, Q2 and Q4. Both push the wide filter and Top-N.
- Q2 counts 485,939 referrers. A nested count needs both the leaf and every
  enclosing validity. Parquet materializes 43 MB for that count. Q6 selects
  ten events but imports 198 MB of arrays from one row group of 122,880.
- SF1 orders have 6,001,215 items of five fields and matching flat lines.
  Both hosts push UNNEST through the views and pass the inner filters.
  Q10 delivers 239,470 rows. Q11 still exports all items for grouping.
  On DuckDB Vortex this costs 533 ms CPU, including expanding the list in
  the scan. Letting DuckDB expand it took 403 ms in the baseline sample.
- Length alone reads one Parquet path for repetition levels. Q9 tests
  1.5M parents and emits 19,655 elements, yet touches all parent groups.
  Vortex COPY leaves 44.9 MB to read even for lengths in this layout.
- 120k bags of 5–50 pairs yield 86,084 matches for key p17. The 120k
  embeddings are lists of 128 floats. Length needs the single Parquet
  path (61 MB) but only 0.98 MB of decoded arrays.
- The 2,000-case Parquet generator covers nullable structs, lists of pairs,
  lists of lists, maps, projections and page boundaries. The long text,
  fixed cardinality float vectors and host rewrites need separate checks.

Sorted by CPU relative to the faster control. D and F denote DuckDB and
DataFusion, P and V the formats. CPU ms are reader/current/Next. Single
samples show scale only. Work is from Next EXPLAIN ANALYZE scan snapshots,
summed once per scan. Columns with decode work include validity. Positions
are selected decoder inputs in millions, counting a list once per parent.
The counters cannot see individual elements inside a packed array.
Decoded MB measure arrays, including work beyond the selected positions.

| Scan | Request | CPU ms | Ratio | Cols | MB read | MB decoded | M positions |
|---|---|---:|---:|---:|---:|---:|---:|
| FP2 | referrer count | 60.8/13.4/180.2 | 13.45 | 3 | 10.150 | 43.27 | 1.500 |
| FP9 | outer filter | 371.2/85.9/394.6 | 4.59 | 2 | 14.523 | 48.95 | 3.000 |
| DP2 | referrer count | 50.4/1613.1/228.6 | 4.54 | 3 | 10.150 | 43.27 | 1.500 |
| DP6 | ten events | 222.5/126.1/382.4 | 3.03 | 13 | 19.863 | 197.90 | 0.123 |
| DP5 | URL length | 51.8/1419.9/138.9 | 2.68 | 4 | 4.366 | 41.36 | 1.343 |
| FP12 | flat join | 422.5/141.6/377.7 | 2.67 | 5 | 10.969 | 50.71 | 3.577 |
| FV2 | referrer count | 49.7/27.0/67.9 | 2.51 | 3 | 4.963 | 5.07 | 1.500 |
| FP6 | ten events | 167.5/153.9/374.0 | 2.43 | 13 | 19.863 | 197.90 | 0.123 |
| DP4 | group by OS | 23.8/1692.5/57.6 | 2.42 | 3 | 0.185 | 3.06 | 1.500 |
| DP1 | region sum | 13.1/2118.9/30.6 | 2.34 | 2 | 0.122 | 2.06 | 1.000 |
| FP3 | wide filter | 167.3/152.2/337.5 | 2.22 | 8 | 18.657 | 188.91 | 1.022 |
| FP1 | region sum | 13.7/24.7/27.9 | 2.04 | 2 | 0.122 | 2.06 | 1.000 |
| FP15 | ten vectors | 134.9/121.7/242.3 | 1.99 | 2 | 61.952 | 62.40 | 0.120 |
| FP5 | URL length | 74.5/96.1/138.8 | 1.86 | 4 | 4.366 | 41.36 | 1.343 |
| FP10 | inner filter | 722.3/399.4/734.6 | 1.84 | 1 | 39.417 | 84.23 | 1.500 |
| DP15 | ten vectors | 254.1/115.2/202.9 | 1.76 | 2 | 61.952 | 62.40 | 0.120 |
| FP4 | group by OS | 26.1/33.7/44.9 | 1.72 | 3 | 0.185 | 3.06 | 1.500 |
| DV11 | by ship mode | 312.2/368.9/532.9 | 1.71 | 1 | 44.923 | 44.76 | 1.500 |
| FV10 | inner filter | 531.0/185.5/294.2 | 1.59 | 1 | 44.923 | 44.76 | 1.500 |
| DP13 | key p17 | 91.9/245.7/130.5 | 1.42 | 1 | 6.132 | 14.57 | 0.120 |
| FP11 | by ship mode | 932.5/534.1/748.5 | 1.40 | 1 | 10.626 | 60.95 | 1.500 |
| FV8 | item count | 306.3/70.7/98.4 | 1.39 | 1 | 44.923 | 44.76 | 1.500 |
| FV11 | by ship mode | 614.8/256.2/355.6 | 1.39 | 1 | 44.923 | 44.76 | 1.500 |
| FV13 | key p17 | 164.4/50.9/70.1 | 1.38 | 1 | 8.582 | 8.63 | 0.120 |
| FV12 | flat join | 649.1/147.7/200.9 | 1.36 | 5 | 28.168 | 28.33 | 1.389 |
| DV14 | vector length | 53.9/41.1/55.0 | 1.34 | 1 | 42.274 | 42.33 | 0.120 |
| DP3 | wide filter | 282.9/272.1/361.0 | 1.33 | 8 | 18.657 | 188.91 | 1.022 |
| FV6 | ten events | 64.4/17.2/22.5 | 1.31 | 13 | 3.831 | 3.06 | 0.008 |
| DV8 | item count | 71.5/77.1/90.2 | 1.26 | 1 | 44.923 | 44.76 | 1.500 |
| DP10 | inner filter | 678.4/1122.1/815.7 | 1.20 | 1 | 39.417 | 84.23 | 1.500 |
| DP9 | outer filter | 649.4/386.1/457.3 | 1.18 | 2 | 14.523 | 48.95 | 3.000 |
| DV13 | key p17 | 73.5/59.3/69.7 | 1.18 | 1 | 8.582 | 8.63 | 0.120 |
| DP12 | flat join | 527.8/419.7/456.7 | 1.09 | 5 | 10.969 | 53.50 | 3.692 |
| FV15 | ten vectors | 22.9/16.7/18.0 | 1.08 | 2 | 2.889 | 2.89 | 0.008 |
| DP7 | Top ten events | 67.5/1727.9/68.4 | 1.01 | 13 | 3.741 | 18.43 | 0.500 |
| FV1 | region sum | 22.8/19.7/19.9 | 1.01 | 2 | 0.105 | 0.10 | 1.000 |
| FV14 | vector length | 150.5/52.6/52.6 | 1.00 | 1 | 42.274 | 42.33 | 0.120 |
| FV9 | outer filter | 155.7/148.4/140.8 | 0.95 | 2 | 48.301 | 48.11 | 1.504 |
| FP14 | vector length | 206.1/241.3/193.9 | 0.94 | 1 | 61.471 | 0.98 | 0.120 |
| DV6 | ten events | 79.2/27.4/25.4 | 0.93 | 13 | 3.831 | 3.06 | 0.008 |
| DV15 | ten vectors | 17.6/20.6/16.2 | 0.92 | 2 | 2.889 | 2.89 | 0.008 |
| FP13 | key p17 | 207.3/158.4/145.6 | 0.92 | 1 | 6.132 | 14.57 | 0.120 |
| DV12 | flat join | 192.8/196.0/174.6 | 0.91 | 5 | 27.684 | 27.35 | 1.389 |
| DV10 | inner filter | 373.2/364.0/328.9 | 0.90 | 1 | 44.923 | 44.76 | 1.500 |
| FV5 | URL length | 52.4/60.9/45.5 | 0.87 | 4 | 3.947 | 3.30 | 1.343 |
| FV4 | group by OS | 36.2/32.1/27.1 | 0.84 | 3 | 0.169 | 1.10 | 1.500 |
| DP11 | by ship mode | 683.2/1162.3/564.9 | 0.83 | 1 | 10.626 | 60.95 | 1.500 |
| DV9 | outer filter | 163.4/184.7/127.9 | 0.78 | 2 | 48.301 | 48.11 | 1.504 |
| DV7 | Top ten events | 45.4/712.1/35.3 | 0.78 | 13 | 1.954 | 1.56 | 0.500 |
| DP14 | vector length | 413.4/475.8/199.6 | 0.48 | 1 | 61.471 | 0.98 | 0.120 |
| FV3 | wide filter | 78.5/52.6/22.0 | 0.42 | 8 | 2.303 | 1.93 | 1.022 |
| DV3 | wide filter | 83.7/51.4/19.0 | 0.37 | 8 | 2.303 | 1.93 | 1.022 |
| FV7 | Top ten events | 514.5/108.9/36.9 | 0.34 | 13 | 1.954 | 1.56 | 0.500 |
| DP8 | item count | 651.5/739.7/191.5 | 0.29 | 1 | 2.307 | 12.19 | 1.500 |
| FP8 | item count | 575.4/613.9/167.7 | 0.29 | 1 | 2.307 | 12.19 | 1.500 |
| DV2 | referrer count | 535.8/740.1/67.0 | 0.13 | 3 | 4.963 | 5.07 | 1.500 |
| DV5 | URL length | 530.2/626.4/56.2 | 0.11 | 4 | 3.947 | 3.30 | 1.343 |
| DV4 | group by OS | 541.8/729.8/38.3 | 0.07 | 3 | 0.169 | 0.17 | 1.500 |
| FP7 | Top ten events | 1255.0/1689.8/59.4 | 0.05 | 13 | 3.741 | 18.43 | 0.500 |
| DV1 | region sum | 499.6/639.5/18.3 | 0.04 | 2 | 0.105 | 0.10 | 1.000 |

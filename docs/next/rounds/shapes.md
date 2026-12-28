# Nested scans

Eight workers, one cold process per arm. 180 executions in 47 s, SHA-256 on
canonical answers within each host and format. DataFusion Q2 returns zero
on both Next readers where both controls count 485,939. All other hashes agree.

DuckDB default Parquet and Vortex COPY, 500k ClickBench events with ten leaves
including nullable strings and repeated text, SF1 orders with five-field items
and their flat lines, 120k bags of 5–50 pairs and 120k lists of 128 floats.
DuckDB casts whole nested results to text for export. SQL and raw plans live
in the shapes benchmark directory.

Ordered by CPU relative to the cheaper control. D and F denote DuckDB and
DataFusion, P and V the formats. CPU ms are reader/current/Next. Work is
Next scan columns, MB and millions of decoded positions from EXPLAIN.
Positions include validity and count lists at parent grain. A packed list is
one column even when its decoder reads every child.

| Scan | Request | CPU ms | Ratio | Columns | MB | M positions |
|---|---|---:|---:|---:|---:|---:|
| DP1 | region sum | 16.1/2666.5/1953.9 | 121.36 | 12 | 80.186 | 6.000 |
| DP4 | group by OS | 22.8/2418.9/2101.7 | 92.18 | 12 | 80.186 | 6.000 |
| DP2 | referrer count | 52.1/1864.5/1786.6 | 34.29 | 12 | 80.186 | 6.000 |
| DP5 | URL length | 63.3/1550.0/2080.7 | 32.87 | 12 | 80.217 | 2.716 |
| DP13 | key p17 | 101.9/563.4/1263.2 | 12.40 | 1 | 6.132 | 0.120 |
| FP9 | outer filter | 376.2/79.8/671.8 | 8.42 | 2 | 78.336 | 1.505 |
| FP12 | flat join | 473.4/189.1/738.0 | 3.90 | 5 | 80.093 | 2.242 |
| FP6 | ten events | 140.0/139.7/418.0 | 2.99 | 13 | 19.863 | 0.123 |
| DP3 | wide filter | 194.0/315.1/555.8 | 2.86 | 13 | 20.274 | 1.022 |
| DP12 | flat join | 536.0/386.0/968.2 | 2.51 | 5 | 80.093 | 2.242 |
| FP3 | wide filter | 191.2/185.5/429.4 | 2.31 | 8 | 18.657 | 1.022 |
| DP15 | ten vectors | 270.4/130.3/300.4 | 2.31 | 2 | 61.952 | 0.120 |
| FP15 | ten vectors | 129.9/140.2/290.4 | 2.24 | 2 | 61.952 | 0.120 |
| DP6 | ten events | 231.4/272.9/482.7 | 2.09 | 13 | 19.863 | 0.123 |
| DP9 | outer filter | 740.9/425.8/887.5 | 2.08 | 2 | 78.336 | 1.505 |
| FP10 | inner filter | 893.3/524.2/1090.6 | 2.08 | 1 | 71.432 | 1.500 |
| FP5 | URL length | 84.9/121.9/165.5 | 1.95 | 4 | 4.366 | 1.343 |
| DP10 | inner filter | 692.5/1195.2/1264.0 | 1.83 | 1 | 71.432 | 1.500 |
| FP2 | referrer count | 60.6/14.1/25.6 | 1.82 | 3 | 0.000 | 1.500 |
| FP1 | region sum | 16.8/26.4/29.9 | 1.78 | 2 | 0.122 | 1.000 |
| FP11 | by ship mode | 881.9/578.0/995.1 | 1.72 | 1 | 71.432 | 1.500 |
| FP13 | key p17 | 189.2/148.8/244.5 | 1.64 | 1 | 6.132 | 0.120 |
| FP4 | group by OS | 29.9/35.3/46.7 | 1.56 | 3 | 0.185 | 1.500 |
| FP14 | vector length | 200.9/241.4/308.5 | 1.54 | 1 | 61.471 | 0.120 |
| FV10 | inner filter | 491.3/189.4/289.9 | 1.53 | 1 | 44.923 | 1.500 |
| FV13 | key p17 | 176.0/51.9/78.4 | 1.51 | 1 | 8.582 | 0.120 |
| DV2 | referrer count | 515.6/675.4/770.1 | 1.49 | 12 | 80.457 | 6.000 |
| DP11 | by ship mode | 848.3/1145.0/1246.1 | 1.47 | 1 | 71.432 | 1.500 |
| DV14 | vector length | 52.4/45.5/65.2 | 1.43 | 1 | 42.274 | 0.120 |
| FV11 | by ship mode | 610.4/248.2/353.5 | 1.42 | 1 | 44.923 | 1.500 |
| DV1 | region sum | 516.6/647.8/719.9 | 1.39 | 12 | 80.457 | 6.000 |
| DV13 | key p17 | 75.0/60.4/81.5 | 1.35 | 1 | 8.582 | 0.120 |
| DV8 | item count | 79.4/88.5/106.4 | 1.34 | 1 | 44.923 | 1.500 |
| DV4 | group by OS | 577.0/736.9/752.3 | 1.30 | 12 | 80.457 | 6.000 |
| DV5 | URL length | 577.5/626.4/742.5 | 1.29 | 12 | 80.457 | 2.716 |
| FV6 | ten events | 87.2/26.4/32.7 | 1.24 | 13 | 3.831 | 0.008 |
| FV12 | flat join | 668.2/165.5/201.9 | 1.22 | 5 | 27.926 | 1.389 |
| FV8 | item count | 326.5/84.2/100.4 | 1.19 | 1 | 44.923 | 1.500 |
| DP8 | item count | 681.8/766.1/798.1 | 1.17 | 1 | 71.432 | 1.500 |
| DV11 | by ship mode | 360.4/372.3/402.8 | 1.12 | 1 | 44.923 | 1.500 |
| DV12 | flat join | 199.3/203.1/221.5 | 1.11 | 5 | 28.424 | 1.389 |
| FP8 | item count | 688.0/821.7/764.6 | 1.11 | 1 | 71.432 | 1.500 |
| DV10 | inner filter | 443.4/420.9/426.9 | 1.01 | 1 | 44.923 | 1.500 |
| DP7 | Top ten events | 85.9/2749.7/86.8 | 1.01 | 13 | 3.741 | 0.500 |
| DV15 | ten vectors | 16.3/23.5/16.1 | 0.99 | 2 | 2.889 | 0.008 |
| FV5 | URL length | 63.7/73.1/62.8 | 0.99 | 4 | 3.947 | 1.343 |
| DV9 | outer filter | 187.3/184.8/178.4 | 0.97 | 2 | 48.301 | 1.504 |
| FV14 | vector length | 154.3/58.9/55.8 | 0.95 | 1 | 42.274 | 0.120 |
| FV15 | ten vectors | 25.1/16.9/16.0 | 0.95 | 2 | 2.889 | 0.008 |
| FV1 | region sum | 21.3/22.0/19.6 | 0.92 | 2 | 0.105 | 1.000 |
| FV4 | group by OS | 35.0/32.7/29.1 | 0.89 | 3 | 0.169 | 1.500 |
| FV9 | outer filter | 144.5/141.9/120.2 | 0.85 | 2 | 48.301 | 1.504 |
| DV7 | Top ten events | 59.9/747.7/49.4 | 0.82 | 13 | 1.954 | 0.500 |
| DP14 | vector length | 414.3/482.7/340.2 | 0.82 | 1 | 61.471 | 0.120 |
| DV6 | ten events | 74.7/29.9/23.5 | 0.79 | 13 | 3.831 | 0.008 |
| FV2 | referrer count | 53.5/28.0/21.5 | 0.77 | 3 | 0.000 | 1.500 |
| FV3 | wide filter | 90.9/50.8/22.3 | 0.44 | 8 | 2.303 | 1.022 |
| DV3 | wide filter | 58.8/51.2/20.1 | 0.39 | 13 | 3.804 | 1.022 |
| FV7 | Top ten events | 521.2/98.4/36.8 | 0.37 | 13 | 1.954 | 0.500 |
| FP7 | Top ten events | 1511.0/2020.7/57.3 | 0.04 | 13 | 3.248 | 0.377 |

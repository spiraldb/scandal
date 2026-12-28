# Nested scans

All 180 executions agree by SHA-256 within each host, including across formats.
Eight workers, fresh processes one at a time, 40 s for the round. DuckDB
casts whole nested results to text for export. Its default Parquet writer
and Vortex COPY produce 525 MiB together. The shapes benchmark directory
holds generation SQL, queries in number order, plans and answers by hash.

20 of 60 CPU ratios exceed 1.3 before rounding. FP2 and FP9 lead the losses.
Flat DataFusion Parquet controls on eight workers (11 alternating pairs
against the base) give CPU ratios T6 0.994, C21 0.981 and C23 0.992.

- 500k ClickBench events have ten leaves including nullable text inside a
  second struct. Both hosts hand over the field aggregates in Q1, Q2 and Q4.
  Q2 counts 485,939 referrers. Parquet reads 10.15 MB for the definition
  levels and produces 0.19 MB of masks. Current Scandal on DataFusion reads
  0.52 MB. Next's scalar statistics path accepts only top-level fields.
- Nested leaves use the flat selection kernels for dictionary codes and
  supported plain layouts. Grouping sees the dictionary. Q5 retains URL codes
  and entries (13.33 MB). SQL character length stays in the host. A byte
  length would give a different answer for non-ASCII text.
- V2 values inflate on demand. V1 combines levels and values. Scalar page
  headers give parent boundaries without an index. A repeated path without
  usable cuts still walks its level streams. For Q6 only ten events are
  selected but their string views hold a 104.87 MB decompressed body page.
- SF1 orders contain 6,001,215 items of five fields with matching flat lines.
  Q9 tests 1.5M parents, passes 4,883 and emits 19,655 items. List boundaries
  and selected elements account for 0.87 MB. The customer filter uses 12 MB.
  Q10 filters elements and delivers 239,470 rows.
  Without an element or post filter or limit the scan expands once at output.
  DuckDB drains that output across vectors. DV11 costs 248 ms CPU against
  401 ms for the reader, so handing the list back has no demonstrated edge.
- 120k bags of 5–50 pairs yield 86,084 matches for key p17. The 120k
  embeddings are lists of 128 floats. Ten selected vectors retain 0.97 MB
  including 0.96 MB of IDs and 5,210 bytes for the vectors.
  Q14 and Q15 both pay for the V1 levels and body.
- The Parquet generators exercise nullable structs, long text, 128-float
  lists, nested lists, maps, projection and page cuts. Each runs 2,000 cases.
  An unreadable V2 suffix separately checks that IS NULL uses levels alone.

Sorted by CPU relative to the faster control. D and F denote DuckDB and
DataFusion, P and V the formats. CPU ms are reader/current/Next. Single
samples show scale only. Work is from Next EXPLAIN ANALYZE scan snapshots,
summed once per scan. Columns with decode work include validity. Positions
are selected decoder inputs in millions, counting a list once per parent.
The counters cannot see individual elements inside a packed array.
Decoded MB measure arrays, including work beyond the selected positions.

| Scan | Request | CPU ms | Ratio | Cols | MB read | MB decoded | M positions |
|---|---|---:|---:|---:|---:|---:|---:|
| FP2 | referrer count | 75.3/20.6/63.4 | 3.08 | 3 | 10.150 | 0.19 | 1.500 |
| FP9 | outer filter | 415.5/96.2/259.5 | 2.70 | 2 | 14.523 | 12.87 | 1.505 |
| FV2 | referrer count | 68.2/37.6/80.0 | 2.13 | 3 | 4.963 | 5.07 | 1.500 |
| DP4 | group by OS | 24.2/2605.3/49.8 | 2.06 | 3 | 0.185 | 4.20 | 1.500 |
| DP1 | region sum | 13.1/2271.1/26.3 | 2.01 | 2 | 0.122 | 2.13 | 1.000 |
| FP1 | region sum | 18.0/27.7/33.4 | 1.86 | 2 | 0.122 | 2.13 | 1.000 |
| FP15 | ten vectors | 136.9/145.0/244.2 | 1.78 | 2 | 61.952 | 0.97 | 0.120 |
| DP15 | ten vectors | 243.0/140.1/238.6 | 1.70 | 2 | 61.952 | 0.97 | 0.120 |
| FP4 | group by OS | 32.4/43.7/53.3 | 1.65 | 3 | 0.185 | 4.20 | 1.500 |
| FV10 | inner filter | 627.7/261.6/418.1 | 1.60 | 1 | 44.923 | 44.76 | 1.500 |
| DP13 | key p17 | 99.4/354.9/157.0 | 1.58 | 1 | 6.132 | 14.57 | 0.120 |
| FP10 | inner filter | 946.4/584.1/914.7 | 1.57 | 1 | 39.417 | 38.14 | 1.500 |
| DP6 | ten events | 312.4/140.5/219.9 | 1.57 | 13 | 19.863 | 115.32 | 0.123 |
| DP5 | URL length | 58.1/1994.7/87.9 | 1.51 | 4 | 4.366 | 13.33 | 1.343 |
| FV8 | item count | 334.5/82.1/123.7 | 1.51 | 1 | 44.923 | 44.76 | 1.500 |
| FP12 | flat join | 498.8/176.7/255.4 | 1.45 | 5 | 10.969 | 18.51 | 2.242 |
| FV13 | key p17 | 190.8/61.3/83.8 | 1.37 | 1 | 8.582 | 8.63 | 0.120 |
| DV14 | vector length | 56.8/43.0/58.7 | 1.37 | 1 | 42.274 | 42.33 | 0.120 |
| DV15 | ten vectors | 19.2/13.0/17.5 | 1.35 | 2 | 2.889 | 2.89 | 0.008 |
| DV8 | item count | 82.0/95.4/107.0 | 1.30 | 1 | 44.923 | 44.76 | 1.500 |
| FV11 | by ship mode | 732.1/302.7/381.7 | 1.26 | 1 | 44.923 | 44.76 | 1.500 |
| DP10 | inner filter | 760.9/1238.3/925.2 | 1.22 | 1 | 39.417 | 38.14 | 1.500 |
| FV15 | ten vectors | 22.9/18.7/22.5 | 1.20 | 2 | 2.889 | 2.89 | 0.008 |
| FV6 | ten events | 79.8/25.7/29.9 | 1.16 | 13 | 3.831 | 3.06 | 0.008 |
| FV12 | flat join | 671.3/152.5/177.0 | 1.16 | 5 | 28.907 | 28.33 | 1.389 |
| FP3 | wide filter | 193.1/205.9/213.6 | 1.11 | 8 | 18.657 | 113.96 | 1.022 |
| FP6 | ten events | 194.2/189.3/201.6 | 1.06 | 13 | 19.863 | 115.32 | 0.123 |
| DV10 | inner filter | 400.5/431.2/420.2 | 1.05 | 1 | 44.923 | 44.76 | 1.500 |
| DP2 | referrer count | 60.6/2689.9/62.6 | 1.03 | 3 | 10.150 | 0.19 | 1.500 |
| FV14 | vector length | 168.1/58.8/59.6 | 1.01 | 1 | 42.274 | 42.33 | 0.120 |
| FP5 | URL length | 88.4/127.5/87.2 | 0.99 | 4 | 4.366 | 13.33 | 1.343 |
| FP11 | by ship mode | 1134.4/675.6/666.1 | 0.99 | 1 | 10.626 | 60.95 | 1.500 |
| DV6 | ten events | 74.0/27.4/26.9 | 0.98 | 13 | 3.831 | 3.06 | 0.008 |
| FV4 | group by OS | 38.5/39.1/37.0 | 0.96 | 3 | 0.169 | 1.10 | 1.500 |
| FV1 | region sum | 25.8/26.3/24.6 | 0.95 | 2 | 0.105 | 0.10 | 1.000 |
| DV13 | key p17 | 85.2/83.7/77.9 | 0.93 | 1 | 8.582 | 8.63 | 0.120 |
| FP14 | vector length | 262.0/247.2/229.9 | 0.93 | 1 | 61.471 | 0.98 | 0.120 |
| FV9 | outer filter | 172.4/167.5/139.9 | 0.84 | 2 | 48.301 | 48.11 | 1.504 |
| FP13 | key p17 | 207.6/215.5/171.7 | 0.83 | 1 | 6.132 | 14.57 | 0.120 |
| FV5 | URL length | 68.9/77.3/56.9 | 0.83 | 4 | 3.947 | 3.30 | 1.343 |
| DV7 | Top ten events | 58.8/779.7/45.1 | 0.77 | 13 | 1.954 | 1.56 | 0.500 |
| DV12 | flat join | 254.4/253.9/175.6 | 0.69 | 5 | 27.940 | 27.35 | 1.389 |
| DP7 | Top ten events | 75.3/2763.5/50.6 | 0.67 | 13 | 3.741 | 18.26 | 0.500 |
| DV9 | outer filter | 185.6/220.1/123.9 | 0.67 | 2 | 48.301 | 48.11 | 1.504 |
| DP3 | wide filter | 342.6/359.3/212.2 | 0.62 | 8 | 18.657 | 113.96 | 1.022 |
| DV11 | by ship mode | 401.1/422.2/248.3 | 0.62 | 1 | 44.923 | 44.76 | 1.500 |
| DP14 | vector length | 502.2/321.5/198.0 | 0.62 | 1 | 61.471 | 0.98 | 0.120 |
| DP9 | outer filter | 750.3/424.2/250.1 | 0.59 | 2 | 14.523 | 12.87 | 1.505 |
| DP11 | by ship mode | 967.2/1440.5/492.3 | 0.51 | 1 | 10.626 | 60.95 | 1.500 |
| FV3 | wide filter | 97.4/55.7/27.8 | 0.50 | 8 | 2.303 | 1.93 | 1.022 |
| DP12 | flat join | 689.8/540.0/258.3 | 0.48 | 5 | 10.969 | 18.51 | 2.242 |
| DV3 | wide filter | 77.0/53.0/24.9 | 0.47 | 8 | 2.303 | 1.93 | 1.022 |
| FV7 | Top ten events | 606.6/114.5/43.1 | 0.38 | 13 | 1.954 | 1.56 | 0.500 |
| DP8 | item count | 661.4/741.5/207.3 | 0.31 | 1 | 2.307 | 12.19 | 1.500 |
| FP8 | item count | 680.3/775.6/192.9 | 0.28 | 1 | 2.307 | 12.19 | 1.500 |
| DV2 | referrer count | 590.4/732.7/75.3 | 0.13 | 3 | 4.963 | 5.07 | 1.500 |
| DV5 | URL length | 598.9/733.1/61.6 | 0.10 | 4 | 3.947 | 3.30 | 1.343 |
| DV4 | group by OS | 582.0/768.6/32.7 | 0.06 | 3 | 0.169 | 1.10 | 1.500 |
| FP7 | Top ten events | 1344.2/2039.2/64.1 | 0.05 | 13 | 3.248 | 17.27 | 0.377 |
| DV1 | region sum | 622.7/746.6/18.0 | 0.03 | 2 | 0.105 | 0.10 | 1.000 |

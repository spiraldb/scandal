# Nested scans

All 180 executions agree by SHA-256 within each host, including across formats.
Eight workers, fresh processes one at a time, 39 s for the round. DuckDB
casts whole nested results to text for export. Its default Parquet writer
and Vortex COPY produce 525 MiB together. The shapes benchmark directory
holds generation SQL, queries in number order, plans and answers by hash.

39 of 60 CPU samples beat both controls. 13 exceed 1.3 times the better
control. FP9 and FV2 lead the losses. Q2 counts 485,939 referrers without
data pages on Parquet. DataFusion records 65,825 bytes for planning and
footers outside the scan counters.

- Scalar COUNT, MIN and MAX use resident statistics for the full path.
  One definition per Parquet root row means a missing ancestor contributes
  a null to the leaf and no value to the extremes. The path cannot cross a
  list or map. Projected ordinals map back to physical leaf ordinals.
  Vortex children are stored unmasked. The writer omits their statistics
  under nullable structs. Only a chain of required parents qualifies, with
  exact statistics present. Q2 therefore reads the Vortex child.
- The paired DataFusion CPU ratios below use five alternating pairs at
  eight workers against ae72be2a7. T6 and C21 on Parquet give 1.012 and
  1.006. Differences below 3% are noise.

| Query | Parquet | Vortex |
|---|---:|---:|
| 2 count | 0.289 | 0.981 |
| 9 outer | 0.785 | 0.876 |
| 10 inner | 0.700 | 0.942 |
| 12 join | 1.028 | 0.927 |
| 8 length | 0.888 | 0.945 |

Seven DataFusion Parquet runs per profile, SIGPROF samples. On Q9 packing
Boolean arrays accounted for 40/140 and walking levels for 32. An all-valid
mask now costs one constant. Current Scandal uses Arrow's selective level
reader (27/62 samples in Snappy). Skipping rejected parents while walking
levels would also save constructing their offsets here.
On Q10 rank searches accounted for 318/622. Current Scandal indexes bitmaps
by prefix counts (18/346 in `RowRanks::before` plus popcounts). Next walks
the surviving runs across adjacent boundaries and searches on jumps.
A bitmap index would also avoid expanding fragmented filters into runs.

- 500k ClickBench events have ten leaves including nullable text inside a
  second struct. Both hosts hand over the field aggregates in Q1, Q2 and Q4.
- Nested leaves use the flat selection kernels for dictionary codes and
  supported plain layouts. Grouping sees the dictionary. Q5 retains URL codes
  and entries (13.08 MB). SQL character length stays in the host. A byte
  length would give a different answer for non-ASCII text.
- V2 values inflate on demand. V1 combines levels and values. Scalar page
  headers give parent boundaries without an index. A repeated path without
  usable cuts still walks its level streams. For Q6 only ten events are
  selected but their string views hold a 104.87 MB decompressed body page.
- SF1 orders contain 6,001,215 items of five fields with matching flat lines.
  Q9 tests 1.5M parents, passes 4,883 and emits 19,655 items. List boundaries
  and selected elements account for 0.12 MB. The customer filter uses 12 MB.
  Q10 filters elements and delivers 239,470 rows.
  Without an element or post filter or limit the scan expands once at output.
  DuckDB drains that output across vectors. DV11 costs 240 ms CPU against
  406 ms for the reader, so handing the list back has no demonstrated edge.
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
| FP9 | outer filter | 404.9/94.3/217.9 | 2.31 | 2 | 14.523 | 12.12 | 1.505 |
| FV2 | referrer count | 62.5/36.6/75.5 | 2.06 | 3 | 4.963 | 5.07 | 1.500 |
| DP4 | group by OS | 24.8/2777.0/46.9 | 1.89 | 3 | 0.185 | 4.01 | 1.500 |
| FP15 | ten vectors | 144.7/132.0/245.0 | 1.86 | 2 | 61.952 | 0.97 | 0.120 |
| FP1 | region sum | 17.3/29.7/27.6 | 1.60 | 2 | 0.122 | 2.01 | 1.000 |
| DP1 | region sum | 18.1/2792.0/27.4 | 1.51 | 2 | 0.122 | 2.01 | 1.000 |
| FV10 | inner filter | 572.8/245.3/363.0 | 1.48 | 1 | 44.923 | 44.76 | 1.500 |
| FP4 | group by OS | 30.1/41.3/44.1 | 1.47 | 3 | 0.185 | 4.01 | 1.500 |
| FV6 | ten events | 68.9/18.9/27.3 | 1.44 | 13 | 3.831 | 3.06 | 0.008 |
| FP12 | flat join | 488.5/185.7/251.8 | 1.36 | 5 | 10.969 | 17.76 | 2.242 |
| DV14 | vector length | 87.9/49.2/65.8 | 1.34 | 1 | 42.273 | 42.33 | 0.120 |
| DP5 | URL length | 59.6/2042.2/79.3 | 1.33 | 4 | 4.366 | 13.08 | 1.343 |
| FV13 | key p17 | 192.8/63.9/83.4 | 1.31 | 1 | 8.582 | 8.63 | 0.120 |
| FV8 | item count | 303.6/80.2/103.8 | 1.29 | 1 | 44.923 | 44.76 | 1.500 |
| FV11 | by ship mode | 683.4/296.4/376.2 | 1.27 | 1 | 44.923 | 44.76 | 1.500 |
| FP3 | wide filter | 173.2/203.6/206.0 | 1.19 | 8 | 18.657 | 113.74 | 1.022 |
| FP10 | inner filter | 934.4/568.2/644.5 | 1.13 | 1 | 39.417 | 38.11 | 1.500 |
| DV8 | item count | 86.5/88.3/98.1 | 1.13 | 1 | 44.923 | 44.76 | 1.500 |
| FP6 | ten events | 178.4/151.4/167.7 | 1.11 | 13 | 19.863 | 115.17 | 0.123 |
| DV10 | inner filter | 404.1/421.4/426.7 | 1.06 | 1 | 44.923 | 44.76 | 1.500 |
| FV12 | flat join | 752.9/177.3/185.5 | 1.05 | 5 | 28.424 | 28.33 | 1.389 |
| FV15 | ten vectors | 23.6/22.9/22.7 | 0.99 | 2 | 2.889 | 2.89 | 0.008 |
| FV14 | vector length | 174.3/62.3/61.6 | 0.99 | 1 | 42.274 | 42.33 | 0.120 |
| DV13 | key p17 | 91.3/83.2/81.4 | 0.98 | 1 | 8.582 | 8.63 | 0.120 |
| DV15 | ten vectors | 22.3/20.8/19.9 | 0.96 | 2 | 2.889 | 2.89 | 0.008 |
| DP15 | ten vectors | 324.6/259.3/246.5 | 0.95 | 2 | 61.952 | 0.97 | 0.120 |
| FP14 | vector length | 264.1/315.6/250.9 | 0.95 | 1 | 61.471 | 0.98 | 0.120 |
| DP7 | Top ten events | 72.0/2410.2/67.7 | 0.94 | 13 | 3.741 | 18.25 | 0.500 |
| FV1 | region sum | 25.1/27.5/22.8 | 0.91 | 2 | 0.105 | 0.10 | 1.000 |
| FP5 | URL length | 82.3/109.2/74.1 | 0.90 | 4 | 4.366 | 13.08 | 1.343 |
| DP10 | inner filter | 768.8/1215.3/676.3 | 0.88 | 1 | 39.417 | 38.11 | 1.500 |
| FP11 | by ship mode | 1139.3/663.7/580.8 | 0.88 | 1 | 10.626 | 60.20 | 1.500 |
| FV4 | group by OS | 41.5/40.0/34.2 | 0.86 | 3 | 0.169 | 1.10 | 1.500 |
| DV6 | ten events | 83.7/34.7/28.7 | 0.83 | 13 | 3.831 | 3.06 | 0.008 |
| FV9 | outer filter | 152.9/161.5/123.6 | 0.81 | 2 | 48.301 | 48.11 | 1.504 |
| FP2 | referrer count | 79.9/15.7/12.6 | 0.80 | 0 | 0.000 | 0.00 | 0.000 |
| DP14 | vector length | 522.9/282.6/225.3 | 0.80 | 1 | 61.471 | 0.98 | 0.120 |
| DV12 | flat join | 231.7/226.1/176.7 | 0.78 | 5 | 27.684 | 27.35 | 1.389 |
| FV7 | Top ten events | 561.4/57.8/44.4 | 0.77 | 13 | 1.954 | 1.56 | 0.500 |
| FV5 | URL length | 63.9/64.1/46.9 | 0.73 | 4 | 3.947 | 3.30 | 1.343 |
| DV7 | Top ten events | 61.3/759.0/44.1 | 0.72 | 13 | 1.954 | 1.56 | 0.500 |
| DP13 | key p17 | 134.1/279.2/96.0 | 0.72 | 1 | 6.132 | 14.56 | 0.120 |
| DV9 | outer filter | 167.2/177.9/115.4 | 0.69 | 2 | 48.301 | 48.11 | 1.504 |
| DP6 | ten events | 320.5/354.1/209.3 | 0.65 | 13 | 19.863 | 115.17 | 0.123 |
| FP13 | key p17 | 241.8/220.0/142.3 | 0.65 | 1 | 6.132 | 14.56 | 0.120 |
| DV11 | by ship mode | 405.5/427.2/239.7 | 0.59 | 1 | 44.923 | 44.76 | 1.500 |
| DP3 | wide filter | 348.7/387.6/191.3 | 0.55 | 8 | 18.657 | 113.74 | 1.022 |
| DP12 | flat join | 676.4/502.3/264.3 | 0.53 | 5 | 10.969 | 17.76 | 2.242 |
| DP11 | by ship mode | 910.9/1376.3/433.3 | 0.48 | 1 | 10.626 | 60.20 | 1.500 |
| DP9 | outer filter | 712.8/465.5/221.4 | 0.48 | 2 | 14.523 | 12.12 | 1.505 |
| DV3 | wide filter | 91.4/61.9/23.0 | 0.37 | 8 | 2.303 | 1.93 | 1.022 |
| FV3 | wide filter | 100.7/57.2/21.0 | 0.37 | 8 | 2.303 | 1.93 | 1.022 |
| FP8 | item count | 617.3/718.1/172.6 | 0.28 | 1 | 2.307 | 12.19 | 1.500 |
| DP8 | item count | 711.4/806.9/173.9 | 0.24 | 1 | 2.307 | 12.19 | 1.500 |
| DP2 | referrer count | 60.3/2686.3/9.0 | 0.15 | 0 | 0.000 | 0.00 | 0.000 |
| DV2 | referrer count | 576.1/684.8/70.4 | 0.12 | 3 | 4.963 | 5.07 | 1.500 |
| DV5 | URL length | 646.1/673.8/60.0 | 0.09 | 4 | 3.947 | 3.30 | 1.343 |
| DV4 | group by OS | 608.4/714.9/31.5 | 0.05 | 3 | 0.169 | 1.10 | 1.500 |
| FP7 | Top ten events | 1338.4/2112.1/60.5 | 0.05 | 13 | 3.741 | 18.25 | 0.500 |
| DV1 | region sum | 658.4/724.6/18.7 | 0.03 | 2 | 0.105 | 0.10 | 1.000 |

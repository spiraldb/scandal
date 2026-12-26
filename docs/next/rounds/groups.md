# Grouping in the scan
One thread, resident 65,536 / 1,048,576 rows (upper/lower), ns/input row, COUNT / SUM / MIN / AVG. N means distinct. 100k groups cannot fit in 64K rows.
Median of three rounds under quiet.sh, alternating Rust builds (Ohm 1.100.0-18, defaults disabled, release, no LTO, 16 units). Thread CPU to partial output, including lazy Scandal gathers and DF56 GroupValues + GroupsAccumulator state. DuckDB 2.0 uses EXPLAIN ANALYZE JSON GROUP_BY timing on a resident table, including perfect hash. VARCHAR storage is automatic, so no forced dictionary.
k = (7919 × row) mod groups, second integer 13 × k, string “k” plus decimal k, dictionary i32 codes, value row mod 97 as i64 (DF AVG preconverted to f64). Cardinalities checked before timings. Local harness in /mnt/nvme/sn/bench/groups, results under last.
| Key | Groups | Original | Revised | DF | DuckDB |
|---|---:|---|---|---|---|
| i64 | 10 | 7.5/9.2/9.6/9.0<br>9.1/11.1/9.6/8.9 | 5.2/7.8/8.6/7.0<br>7.0/8.6/9.2/8.3 | 14.5/10.0/8.9/9.7<br>14.9/10.7/10.6/10.5 | 5.1/5.5/5.2/6.0<br>4.8/5.7/5.4/5.9 |
| i64 | 1000 | 8.8/11.1/9.7/8.8<br>8.0/10.8/9.3/8.7 | 5.9/7.8/9.0/6.9<br>5.4/8.7/9.4/8.5 | 14.0/12.6/12.0/12.1<br>13.6/11.9/11.4/11.2 | 5.0/5.6/5.8/6.1<br>4.8/5.7/5.5/6.9 |
| i64 | 100000 | –<br>32.3/33.1/34.8/34.8 | –<br>7.2/9.7/9.9/10.2 | –<br>24.0/24.3/26.6/26.6 | –<br>17.6/18.8/18.3/20.3 |
| i64 | N | 21.4/27.1/18.0/26.8<br>178.7/170.5/158.3/178.8 | 18.9/22.0/14.8/24.1<br>49.2/56.1/36.4/57.0 | 50.1/36.4/29.7/35.9<br>96.3/108.6/93.6/109.4 | 31.2/36.5/30.7/42.6<br>77.3/90.2/84.4/107.3 |
| i64 × 2 | 10 | 22.0/22.3/19.8/18.9<br>24.1/25.7/26.2/25.5 | 19.0/15.9/16.5/15.5<br>20.8/21.9/22.6/22.1 | 44.9/42.8/40.9/41.2<br>48.9/52.5/54.1/53.0 | 4.9/5.5/5.5/6.2<br>4.9/5.7/5.7/6.2 |
| i64 × 2 | 1000 | 24.5/24.8/24.7/24.2<br>24.4/25.9/27.6/27.1 | 22.0/21.5/22.2/21.7<br>23.0/26.3/25.2/24.5 | 45.2/42.5/41.0/41.7<br>47.6/48.9/47.6/48.7 | 16.7/14.4/14.4/15.6<br>12.0/12.5/12.6/13.3 |
| i64 × 2 | 100000 | –<br>81.8/88.1/84.4/88.2 | –<br>35.2/42.1/43.8/42.4 | –<br>57.8/59.4/57.0/56.2 | –<br>19.8/21.6/20.7/22.6 |
| i64 × 2 | N | 83.1/94.7/86.2/98.1<br>184.5/204.2/200.7/193.0 | 53.7/78.4/65.8/82.6<br>90.7/132.4/113.2/139.4 | 83.9/80.5/76.8/82.3<br>130.3/136.6/122.8/149.5 | 31.8/39.5/33.0/43.8<br>94.4/105.8/103.6/104.0 |
| string | 10 | 23.2/24.8/25.5/25.4<br>25.2/25.2/25.5/25.2 | 13.0/16.4/17.3/16.4<br>15.8/19.9/20.2/20.6 | 17.2/16.6/16.1/16.5<br>21.0/20.3/20.7/21.3 | 14.7/11.0/10.6/11.4<br>8.5/9.8/9.1/9.8 |
| string | 1000 | 25.6/25.9/26.6/26.5<br>26.0/26.8/27.2/26.7 | 14.9/17.5/17.5/17.6<br>16.2/19.8/21.1/19.8 | 18.6/19.1/18.9/19.5<br>20.3/20.2/19.8/20.3 | 11.9/12.9/12.2/13.8<br>9.2/10.2/10.9/11.2 |
| string | 100000 | –<br>39.5/41.5/40.1/40.7 | –<br>32.8/38.8/39.4/39.2 | –<br>44.8/46.5/45.5/45.3 | –<br>17.0/18.9/19.3/20.4 |
| string | N | 71.7/83.1/74.1/87.4<br>142.8/151.3/148.6/159.8 | 41.4/50.1/64.3/74.5<br>93.5/125.8/100.4/120.7 | 81.6/63.4/66.6/61.2<br>189.5/195.6/177.8/199.5 | 28.5/35.8/30.0/47.9<br>79.6/88.4/87.6/104.7 |
| dictionary | 10 | 5.8/7.5/8.1/7.4<br>7.6/7.7/8.1/7.6 | 7.3/8.0/9.0/8.1<br>7.8/9.3/10.1/9.4 | 29.4/30.2/28.6/29.7<br>38.7/40.1/40.5/41.7 | –<br>– |
| dictionary | 1000 | 7.7/9.3/8.3/9.3<br>8.0/8.0/8.5/8.0 | 7.6/10.0/9.5/9.8<br>7.9/9.4/10.0/9.3 | 31.6/33.6/31.9/33.6<br>38.0/38.7/37.9/38.0 | –<br>– |
| dictionary | 100000 | –<br>11.4/24.3/10.4/21.2 | –<br>10.6/24.9/12.5/25.6 | –<br>58.3/60.2/62.0/59.4 | –<br>– |
| dictionary | N | 31.1/201.1/21.0/170.6<br>52.4/482.6/56.8/453.9 | 26.3/180.5/24.6/179.9<br>51.9/458.7/46.7/458.5 | 183.9/195.9/179.9/199.7<br>469.0/498.4/466.2/482.3 | –<br>– |
| i64 + string | 10 | 58.1/60.2/59.9/59.3<br>60.0/60.3/62.7/62.9 | 17.7/19.5/20.5/19.3<br>23.5/24.6/25.6/24.8 | 36.4/34.6/33.8/34.5<br>45.5/46.4/45.3/46.4 | 12.9/12.8/13.3/13.7<br>10.7/11.5/11.7/12.4 |
| i64 + string | 1000 | 60.7/60.6/61.2/60.1<br>61.2/61.0/61.3/60.9 | 20.4/21.2/22.1/21.1<br>23.9/24.4/26.4/26.2 | 39.0/36.6/35.7/36.0<br>41.7/43.5/43.1/45.3 | 14.7/14.8/15.8/16.9<br>11.8/12.7/12.9/13.3 |
| i64 + string | 100000 | –<br>81.3/80.6/78.1/79.1 | –<br>41.5/48.2/50.2/51.7 | –<br>48.5/48.1/49.3/50.7 | –<br>20.3/22.7/22.3/25.6 |
| i64 + string | N | 84.3/70.0/58.9/64.4<br>168.9/193.5/179.7/196.4 | 49.7/43.0/38.8/45.7<br>99.3/135.1/114.6/138.4 | 61.9/43.9/44.1/45.1<br>133.6/144.9/127.8/151.1 | 51.9/41.2/34.5/46.3<br>91.8/95.8/89.6/106.5 |

Vortex grouped accumulators use pregrouped ListViews, excluding permutation and grouping. Same four measures, independent of key shape, in cardinality order.
- 65,536 rows, 1.11/1.20/2.38/1.54, 1.21/1.25/40.76/32.46, 5.22/13.32/2304.61/2026.38
- 1,048,576 rows, 0.10/1.06/1.43/1.11, 0.10/1.05/3.65/2.95, 0.57/2.15/228.35/189.21, 6.48/14.69/2387.22/2022.21

One table now probes blocks of 256 using packed words where lossless, comparing columns on hash matches otherwise. Dense ranges use direct slots. The 20% target still fails in 1/140 DF cells and 84/112 DuckDB cells, especially small tuples. Even COUNT alone misses, before SUM/MIN/AVG updates.
The original ran alone and the revision interleaved with DF and Vortex. Six >20% regressions on unchanged dictionary accumulation disappeared with both builds run alone (1M/10 SUM 7.8→7.4, MIN 8.1→8.0). Treat small deltas as noise.
## ClickBench shard 0, one million rows
DataFusion, one partition, five rotating rounds. Process CPU ms off→on for C5 20.9→16.1, C16 24.8→20.7, C17 59.0→57.0, C18 53.4→54.5, C36 20.5→16.8. Read counts unchanged at 14/14/23/23/14.
C17/18 have **no local grouping** in these plans. Removing host aggregation from the aggregate subtree saved 65/60% of query CPU. C36 reduces to ClientIP. C5/16/36 emit 645/1290/1046 kB versus 8000/8000/4000. Draining NextExec with versus without partials adds 24/23/24% of on CPU. Stopping before the final host aggregate saves 31/26/23%. Rows agreed except unordered C18 LIMIT, whose complete 98,484 groups agreed.
Forced SQL keys below (four for C36), decoded arrays in sixteen batches, no sort/limit. Rows are exact batch / adaptive / final. Kernel ns are original / revised / DF local. Total ns are exact / adaptive / singleton / one 1M-row batch / host only.
Overlapping shares of exact replay CPU are savings from substituting DF local, replacing 16 local builds by one, omitting the final merge, and omitting Arrow export. Negative means slower after removal. The last two are isolated stage costs on resident inputs. Host merges via DF GroupValues and sums counts. Each variant checked group cardinality and count distribution.
| C | Rows | Kernel | CPU % | Total ns/input |
|---|---|---|---|---|
| 5 | 80624 80625 79842 | 15.4/16.9/8.7 | 37/-58/20/3 | 21.9/8.2/9.1/34.2/10.8 |
| 16 | 80624 80625 79842 | 14.7/16.2/10.5 | 28/-50/16/3 | 19.8/7.6/13.5/29.4/10.6 |
| 17 | 99250 149451 98484 | 63.3/27.3/35.2 | -20/-33/25/7 | 40.1/23.2/40.9/53.8/36.9 |
| 18 | 99250 149451 98484 | 63.4/28.0/37.4 | -24/-28/20/8 | 39.2/23.2/42.5/48.1/36.9 |
| 36 | 81384 87179 68330 | 103.7/28.2/33.8 | -16/-55/19/3 | 36.0/21.8/38.2/55.9/34.7 |

Keep runs and singleton states. Runs avoid a local table on these clustered keys. Exact batch grouping reduces merge rows further on C17/18, but costs more than it saves. On C5/16 sparse exact grouping still trails DF.
On one million scattered i64 COUNT, 1k groups cost 5.0 exact vs 8.9 adaptive vs 11.4 singleton. All distinct cost 155/106/107. With 100k groups every 64K batch is unique, but one 1M batch costs 10.3 vs 62.9/30.9/20.3, including the merge. This models reuse, excluding incremental key retention.
A worker would need a memory grant for owned keys and states, dictionary reconciliation across batches, ordered merging where required, and a way to yield a full or final table under backpressure and release it on cancellation. No engine change.
Ohm CI profile passed 35 grouping tests (1 ignored) and 2,000 generated cases. loc.py crates/scandal 91,125→91,064 (−61). [Earlier group exploration study](group-exploration.md).

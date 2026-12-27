# Vortex at eight partitions

**The per-query bar is still missed.** [All 210 pairs by suspected cause](zonecut.csv) include peaks, partials, CPU, reads, bytes, jobs, idle turns, cuts and wakes.
At c0767b8c with slicefix and hostserial, 77 of 87 suite losses persisted and 18 others appeared. A loss means over 5% more wall time than present.
DataFusion retained 13/16 T and 19/23 C losses, with 15/22 T and 29/43 C losses overall. DuckDB retained 18/19 and 27/29, with 19 and 32 overall.
Across the 37 below, DataFusion losses went from 27 to 18 and DuckDB from 32 to 25. All answers matched.

T6 had 755/761 owner jobs on DataFusion/DuckDB. Both queues were empty on 4,695/4,696 and 5,489/5,491 idle turns.
Both made 732 cuts, peaked at one and emitted 733 partials vs 46. Now eight owners emit 11/10 partials with 104/138 empty turns.
C2 already reached eight but made 12,177 partials on both hosts vs 1,500. Now it makes 122 on DataFusion and 101 on DuckDB.
Each scalar combines whole disjoint proofs with residual rows per measure. The owner prices a covered answer before dividing the remaining work.
Large mixed dictionaries skip scalar intersections and retain the exact mask for codes. Rejected keys no longer split grouping.
Extra checks on C1, C7 and C29 all finished within 5% or faster. C7 fell from about 2,640/3,797 partials to 192 on both, still over on reads.
C22 and C31 now take at most 1.05× present wall time. C27 still loses at eight owners with 1.75×/1.81× CPU. Other cause labels are hypotheses from suite-wall.
T1 had 118 four-byte gaps in one call trace. Funded private pieces now join across cheap padding even on busy short links.
For the 15 ranked C queries, reads total 21,026/20,434 and 18,850/19,155 here. Both hosts exceed 110% on T1, T2, T7, T13, T16, T20, C13, C14, C21, C22 and C27.
T1 still issues separate runs and emits 12 grouped partials vs one. DataFusion T20 emits 11 vs one. Other paired partial counts fit 2× present output batches.
Peaks trail in 14 DataFusion and five DuckDB queries. Of these, DataFusion T5, T8, T17, T22, C16, C17, C28 and DuckDB T2, T11 recorded idle turns with work queued.
Credit and pending wakes can keep a queued job from running. Peaks cannot establish parity throughout supply.

TPC-H SF1 and all 100 ClickBench files. C ranking sums positive suite losses at eight across both hosts. Ohm 1.100.0-18 release, defaults and LTO off, 16 units.
Raised glibc thresholds, quiet.sh, alternating pairs. Three rounds except two for base DataFusion C outside this table. Compare within pairs only.
Temporary counters tracked simultaneous claims/leases per scan. Peaks are maxima, other figures medians. Reads include opens within queries.
Base multi-scan partials use scan order and bytes. Fixed scans identify aggregates directly. C0 and C6 need no data scan.
Cells show owner/present wall ratio followed by present/owner peaks and reads. Fixed is 730fdf5e.

|Query|DataFusion base|DataFusion fixed|DuckDB base|DuckDB fixed|
|---|---|---|---|---|
|T1|0.20× 1/8 13/137|0.16× 1/8 13/89|0.54× 1/8 12/138|0.46× 1/8 12/85|
|T2|1.12× 7/6 44/54|1.13× 7/6 44/51|4.16× 8/5 37/52|5.41× 8/6 36/49|
|T3|0.91× 8/8 160/155|0.98× 8/8 164/106|1.17× 8/8 163/153|1.28× 8/8 164/110|
|T4|0.81× 8/7 90/107|0.73× 8/7 94/83|1.07× 8/8 95/108|1.03× 8/8 91/84|
|T5|0.96× 8/7 214/205|1.04× 8/7 221/205|3.66× 8/8 176/111|1.95× 8/8 192/170|
|T6|12.56× 8/1 112/87|1.02× 8/8 111/50|14.17× 8/1 111/89|1.13× 8/8 110/44|
|T7|1.41× 8/6 112/202|1.39× 8/6 129/146|1.38× 8/8 124/206|1.33× 8/8 125/141|
|T8|2.38× 8/6 252/189|2.89× 7/6 255/132|2.32× 8/6 206/217|3.14× 8/6 201/155|
|T9|1.16× 8/6 282/248|1.25× 8/6 277/146|2.21× 8/8 253/159|2.49× 8/8 270/118|
|T10|1.12× 8/8 200/169|1.04× 8/8 202/123|1.15× 8/8 184/167|1.26× 8/8 188/108|
|T11|1.26× 8/5 43/46|1.29× 8/5 44/41|1.42× 8/5 22/25|1.49× 8/5 22/22|
|T12|1.04× 8/8 77/142|0.98× 8/8 78/77|1.29× 8/8 74/139|1.59× 8/8 74/78|
|T13|1.23× 8/7 33/111|0.99× 8/8 34/41|0.95× 8/8 21/99|0.96× 8/8 20/27|
|T14|1.09× 8/8 154/138|1.04× 8/8 156/107|1.36× 8/8 159/137|1.16× 8/8 160/117|
|T15|2.06× 8/8 313/167|1.74× 8/8 311/102|1.83× 8/8 162/106|1.83× 8/8 160/49|
|T16|1.02× 8/6 17/23|1.03× 8/5 18/22|1.13× 8/5 13/21|1.16× 8/5 13/19|
|T17|1.47× 7/7 165/128|1.07× 8/7 171/77|3.32× 8/8 155/92|3.80× 8/8 154/62|
|T18|2.93× 8/8 160/132|2.65× 8/6 162/71|1.59× 8/8 156/144|1.58× 8/8 151/92|
|T19|1.18× 8/8 79/162|1.13× 8/8 76/83|1.35× 8/8 79/152|1.38× 8/8 79/84|
|T20|0.51× 8/8 35/126|0.53× 7/7 37/72|0.35× 8/8 32/142|0.36× 7/8 31/68|
|T21|1.17× 8/8 368/369|1.53× 8/8 363/285|1.43× 8/8 360/364|1.63× 8/8 365/267|
|T22|1.09× 7/5 21/27|0.99× 8/6 22/19|1.35× 8/8 19/26|1.33× 8/6 19/19|
|C22|1.69× 8/8 2416/3868|0.84× 8/8 2430/2737|3.18× 8/8 2464/3682|0.86× 8/8 2344/2706|
|C27|2.48× 8/8 1574/2692|2.32× 8/8 1577/2090|2.09× 8/8 1578/2542|1.46× 8/8 1576/2117|
|C31|1.49× 8/8 1349/2230|1.02× 8/8 1325/1275|1.39× 8/8 1327/2196|1.00× 8/8 1326/1373|
|C28|0.99× 8/8 1832/3577|1.08× 8/7 1829/2002|1.01× 8/8 1843/3590|1.03× 8/8 1863/2004|
|C13|1.10× 8/8 772/1446|1.06× 8/8 773/947|1.14× 8/8 761/1427|0.94× 8/8 763/900|
|C25|0.40× 8/8 633/893|0.12× 8/8 623/623|3.31× 8/8 614/883|0.42× 8/8 610/619|
|C2|6.76× 8/8 552/658|1.20× 8/8 552/402|7.30× 8/8 540/647|1.07× 8/8 541/377|
|C23|1.32× 8/8 3401/3410|1.10× 8/8 3389/2460|3.06× 8/8 1368/1157|1.16× 8/8 1349/1055|
|C20|2.21× 8/8 2291/1859|1.09× 8/8 2286/1528|2.31× 8/8 2278/1859|1.23× 8/8 2276/1633|
|C30|1.33× 8/8 1234/1824|0.83× 8/8 1246/1194|1.50× 8/8 1222/1780|0.94× 8/8 1222/1244|
|C14|1.27× 8/7 698/1032|0.94× 8/8 698/836|0.98× 8/8 682/1022|1.02× 8/8 683/826|
|C24|1.01× 8/8 331/413|0.17× 8/8 331/330|5.15× 8/8 335/393|1.11× 8/8 343/335|
|C17|1.19× 8/7 1164/1457|1.28× 8/7 1162/978|1.23× 8/8 1158/1444|1.19× 8/8 1159/913|
|C21|1.45× 8/8 1640/2582|0.73× 8/8 1646/2068|1.29× 8/8 1636/2433|0.67× 8/8 1632/2173|
|C16|1.25× 8/8 1165/1409|1.19× 8/7 1159/964|1.15× 8/8 1154/1387|1.13× 8/8 1163/880|

Release passed 172 counted core tests, 6,250 generated variants over 2,000 seeds, Vortex differential 16, cuts both ways and seam,
Parquet differential 21, planner 616, lattice_review 6, ownreview 2, mixed 2,000 seeds per mode and 30 DataFusion Parquet serial checks at 1 and 8.
Skipped ignored timings, exact_reads and empty projection. Stopped extra 2,000-seed seam after standard passed. One test sorts pages issued together.

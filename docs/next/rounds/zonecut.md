# Vortex at eight partitions

[Per-query counts and turn traces](zonecut.csv) group all 65 queries per host by suspected cause.
A loss means owner took over 1.05× present wall. Base c0767b8c includes slicefix and hostserial.
DataFusion retained 13/16 T and 19/23 C suite losses, with 15 T and 29 C losses in all.
DuckDB retained 18/19 T losses, with 19 T losses in all. Its C screen continues.
Through 730fdf5e, T losses number 10 and 18. The per-query bar is still missed.
T6 tried 755/761 jobs on DataFusion/DuckDB. Of 4,696/5,491 idle turns, 4,695/5,489 found both queues empty.
Both cut 732 times, peaked at one owner and emitted 733 partials vs 46. Now both reach eight,
with 11/10 partials and 104/138 empty turns. A scalar folds disjoint certificates with each measure’s residual rows.
A covered proof precedes division. Idle workers can take balanced physical suffixes. Rejected keys pay no grouping setup.
A mixed dictionary uses its code mask directly when scalar intersections exceed a probe per output word, with a one-word minimum.
T1 had 118 four-byte gaps in one call trace. Charge small padding on private funded pieces even when they fill their slots.
T1 still splits physically adjacent columns across requests. Parallel grouping yields 12 partials vs one.

Ohm 1.100.0-18 release, defaults and LTO off, 16 units. Raised glibc thresholds, quiet.sh, paired alternating arms.
SF1 and 100 ClickBench files. C order sums positive eight-way losses in suite-wall.csv on sn-suite.
Three rounds except two on DataFusion C outside this table. Compare only within pairs. Counts include opens for reads.
Each cell gives wall ratio, peak simultaneous claims/leases and read calls. Counts are present/owner.
Peaks are scan maxima across rounds. Other columns are medians. Empty counts idle with neither fresh nor ready work.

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
|C28|0.99× 8/8 1832/3577|1.08× 8/7 1829/2002|1.01× 8/8 1843/3590|…|
|C13|1.10× 8/8 772/1446|…|1.14× 8/8 761/1427|…|
|C25|0.40× 8/8 633/893|…|3.31× 8/8 614/883|…|
|C2|6.76× 8/8 552/658|…|7.30× 8/8 540/647|…|
|C23|1.32× 8/8 3401/3410|…|3.06× 8/8 1368/1157|…|
|C20|2.21× 8/8 2291/1859|…|2.31× 8/8 2278/1859|…|
|C30|1.33× 8/8 1234/1824|…|1.50× 8/8 1222/1780|…|
|C14|1.27× 8/7 698/1032|…|0.98× 8/8 682/1022|…|
|C24|1.01× 8/8 331/413|…|5.15× 8/8 335/393|…|
|C17|1.19× 8/7 1164/1457|…|1.23× 8/8 1158/1444|…|
|C21|1.45× 8/8 1640/2582|…|1.29× 8/8 1636/2433|…|
|C16|1.25× 8/8 1165/1409|…|1.15× 8/8 1154/1387|…|

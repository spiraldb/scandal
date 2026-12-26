# Pricing a cut before opening

On slice2 one worker opened all 339 row-bearing leaves of hits full at eight workers.
The first and last opens were 24.21 ms apart. The first decode started 27.76 ms after
the first open. All seven peers parked for at least 24.05 ms each. One spent 0.14 ms
issuing reads. Two readers served the file.

In a slice2 replay of simulated lineitem full at 32 workers, three independent footer GETs
unlocked 74 data GETs. None needed another data GET to find its bytes. Only 64 could start
before a data completion, leaving ten waiting for slots. At 140 ms the last file got a single
99,709,480 byte GET. It took the ordinary 30 ms plus 997 ms at 100 MB/s per connection.
The only delayed GET finished at 261 ms. Grouping serialized a file on one connection.

Dense direct projections price each distinct end once. They assume cheap slices unless all
crossings are unknown and span the region. Then the whole pack could wait on one decode,
so required opens can still establish cheaper cuts. Descendants use the fraction of shared
decodes needing materialization to price serial rows and extra views. Known cuts stay exact.
Each early crossing gets one full decode key. Fixed inputs let the decoder open it too.
Anywhere arrays stay encoded. Whole pages and previously hidden frames materialize once.
Children slice the result. No extra reads or new format declarations.

Bursty footer completions can inflate the estimated bytes per round trip. For padded reads
the core limits this estimate to the larger of active bytes and the host estimate, while
allowing a full queue to use all slots. Contiguous reads keep the measured price.

## Paired medians

Same files and queries as slice.md. H and V are hits and lineitem Vortex, P means Parquet, R simulated.
W has 1,048,576 rows in 12 single-frame Zstd leaves. Five alternating rounds per case under quiet.sh
(three for Parquet and RV full 8), 115 s limit. Ohm 1.100.0-18 release, defaults and LTO off,
16 codegen units, join-counts and remote. Temporary joined driver, slice2 ee2432e1, row counts checked.
Work columns are slice3. Order is 1/8/32 except H, W and RV full at 8/32 and RH at 8. Dashes mean unpaired.

|Scan|43a4e82a ms|slice2 ms|slice3 ms|Reads|MB|CPU ms|
|---|---:|---:|---:|---:|---:|---:|
|H full|55.32/53.71|–|54.79/51.00|392/395|90.775/90.790|212.61/284.65|
|H seven|3.75/3.44|–|3.59/3.57|24/24|4.001/4.001|17.45/15.55|
|RH full|313.11|–|323.92|94|90.842|124.55|
|RV full|–/864.19|784.16/–|321.32/321.75|163/165|299.624/299.624|222.99/223.61|
|V seven|51.72/19.20/16.62|46.31/18.61/17.10|45.56/19.26/17.21|94/149/193|39.802/39.802/39.802|65.85/83.82/88.51|
|RV seven|512.91/397.04/329.94|468.55/268.14/271.68|253.02/309.27/163.12|96/103/104|74.805/74.805/74.805|98.66/104.91/106.08|
|W full|–|42.98/42.48|43.61/44.06|12/12|100.606/100.606|81.29/82.00|
|RHP full|–|712.55/364.49/369.55|711.12/376.02/370.20|11/11/11|118.094/118.094/118.094|511.90/708.51/704.65|
|RHP seven|–|126.78/110.59/110.75|126.76/110.97/110.70|11/11/11|8.390/8.390/8.390|28.61/46.76/47.06|
|RP full|–|2221.46/502.97/424.76|2238.56/454.19/417.06|96/86/91|307.406/307.406/307.406|1894.94/2265.17/3450.69|
|RP seven|–|704.76/253.52/258.26|696.18/253.27/256.05|96/96/96|78.276/78.276/78.276|440.85/837.21/1038.96|
|RP q1|–|923.16/378.15/348.12|901.52/374.55/334.49|106/184/152|78.278/78.282/78.280|606.82/1020.24/1291.14|

All six target medians were within 5% of 43a4e82a or faster. RV full 32 traded 93 GETs
for 165. Remote Parquet and local V seven stayed within 3.5% of slice2 or faster.
W cost 1.5% and 3.7% more, always 12 reads and 12 decodes. A misaligned whole-page
test also checks endpoint values and rejects a second decode. RV seven at 8 lost part
of its gain. GETs rose from 81 to 103 against slice2. The five times were 317, 317,
154, 154 and 309 ms. The 309 ms median is 15% behind slice2 and 22% ahead of 43a4e82a.

Ohm passed 583 planner tests, lattice_review 6, ownreview 2, mixed 2,000 seeds per mode,
counted core 150 (32 library), Vortex differential 16, Parquet 20, compressed pages default
and inline, generated_cases 2,000 seeds / 6,250 variants, zero skipped. Timing and exact_reads
ignores stayed disabled. No formatting or Clippy.

# Concurrent queries

Each cell gives 1, 4 and 16 clients, in that order. Each issues a different permutation of
T1, T3, T6, T9, T20, C6, C21, C23 and C42. The short pair is T6 and C6.
Each process gets eight cores and eight host workers, one DuckDB database with a
connection per client or one Tokio runtime with a DataFusion context per client.
Next shares one Store. Hits count successful lookups during queries, including reuse
within a client. DuckDB HTTP paths include the client to pace the link separately,
so those hits exclude reuse between clients. DataFusion uses one namespace.

Run benchmarks/arms/streams/fixture.py DIR DUCK_EXAMPLE, then measure.py DIR EXAMPLES
and pass its JSON lines to report.py. The examples are duckdb_native_suites and compare.
The bounded sample takes SF1 orders below key 60000 and matching lines and dimensions,
and one in 32 hits by WatchID hash plus Google URLs from hits_0. Local files are warm.
Each remote request waits 30 ms, then shares 100 MiB/s with its client’s other reads.
Remote counts include HEAD. Peak requests counts the whole process. RSS is the process
high water including registration, host operators, results and allocator. CPU and throughput
cover the query loop including writing answers, excluding registration and the link server.
One run per cell, so small timing differences are inconclusive.

| Host | Format | Link | Reader | Queries/s | CPU ms/query | T6+C6 median/max ms | RSS MiB | Peak requests | Requests | MiB read | Hits |
|---|---|---|---|---|---|---|---|---|---|---|---|
| duck | parquet | local | native | 34.9,96.0,153.6 | 44.9,43.9,32.6 | 7/8,15/26,26/85 | 150,247,525 | – | – | – | – |
| duck | parquet | local | current | 36.0,80.6,94.8 | 41.7,48.6,42.7 | 10/15,12/42,39/152 | 139,213,430 | – | – | – | – |
| duck | parquet | local | next | 37.9,76.0,109.5 | 54.9,45.5,38.1 | 8/10,12/53,22/74 | 148,240,472 | – | – | – | 80,323,1280 |
| duck | parquet | 30 ms | native | 3.4,13.4,50.5 | 55.8,52.5,46.7 | 113/122,107/113,109/148 | 164,232,518 | 16,33,84 | 199,793,3184 | 11.1,44.3,177.2 | – |
| duck | parquet | 30 ms | current | 4.5,17.1,59.4 | 65.1,60.9,54.4 | 78/114,115/216,78/243 | 172,271,619 | 8,18,57 | 112,459,1832 | 14.7,58.6,235.7 | – |
| duck | parquet | 30 ms | next | 3.7,14.5,51.2 | 87.3,74.0,65.5 | 108/177,109/190,121/227 | 174,272,585 | 15,33,107 | 264,1058,4242 | 9.4,37.5,150.0 | 80,320,1280 |
| duck | vortex | local | native | 35.8,107.3,149.1 | 40.7,35.9,32.6 | 7/10,7/25,27/87 | 135,218,441 | – | – | – | – |
| duck | vortex | local | current | 43.6,103.5,143.5 | 33.7,33.8,28.9 | 8/9,10/26,25/172 | 139,229,455 | – | – | – | – |
| duck | vortex | local | next | 46.9,130.2,147.5 | 38.1,29.8,23.0 | 6/7,7/30,19/68 | 141,221,461 | – | – | – | 35,140,550 |
| duck | vortex | 30 ms | native | 6.1,21.4,72.7 | 114.5,109.1,52.7 | 64/122,67/145,70/165 | 156,233,466 | 4,7,21 | 38,153,624 | 18.5,71.8,275.6 | – |
| duck | vortex | 30 ms | current | 6.0,24.0,84.1 | 42.4,35.6,33.3 | 58/78,58/86,72/107 | 164,252,583 | 4,9,26 | 46,188,731 | 10.4,42.0,167.4 | – |
| duck | vortex | 30 ms | next | 3.8,14.5,56.2 | 47.9,42.5,36.7 | 105/173,109/178,114/192 | 158,242,512 | 5,10,33 | 81,324,1296 | 10.4,41.7,166.8 | 35,140,550 |
| df | parquet | local | native | 55.4,143.9,183.0 | 35.2,32.4,31.1 | 6/8,8/20,19/77 | 126,170,287 | – | – | – | – |
| df | parquet | local | current | 58.2,121.5,175.9 | 39.5,34.0,33.8 | 6/10,5/48,10/107 | 134,174,285 | – | – | – | – |
| df | parquet | local | next | 78.3,190.2,204.4 | 34.9,31.0,32.0 | 5/8,4/19,16/69 | 135,170,278 | – | – | – | 60,1464,7095 |
| df | parquet | 30 ms | native | 4.3,17.0,67.5 | 45.2,39.1,37.0 | 103/171,102/172,102/179 | 121,183,283 | 9,32,104 | 280,1120,4480 | 10.9,43.6,174.5 | – |
| df | parquet | 30 ms | current | 11.1,40.9,131.4 | 49.7,45.7,39.4 | 73/144,73/171,23/231 | 140,199,392 | 11,36,116 | 105,430,1742 | 10.7,42.8,175.0 | – |
| df | parquet | 30 ms | next | 6.4,24.9,92.2 | 47.9,36.8,35.2 | 71/141,70/144,73/171 | 134,166,257 | 16,55,151 | 250,1028,4127 | 9.3,36.9,147.3 | 60,1464,7094 |
| df | vortex | local | native | 49.8,123.9,154.3 | 38.3,30.4,31.5 | 6/9,7/22,30/145 | 129,170,289 | – | – | – | – |
| df | vortex | local | current | 48.2,159.7,206.4 | 30.9,28.3,26.0 | 6/10,5/14,7/114 | 132,174,246 | – | – | – | – |
| df | vortex | local | next | 56.5,158.8,245.5 | 27.4,21.9,20.0 | 6/10,5/22,9/63 | 128,160,249 | – | – | – | 14,125,551 |
| df | vortex | 30 ms | native | 8.8,33.2,106.2 | 43.8,41.2,35.4 | 54/74,55/99,67/134 | 130,165,281 | 6,13,38 | 42,168,657 | 8.3,33.2,133.0 | – |
| df | vortex | 30 ms | current | 11.2,44.0,126.2 | 37.1,31.2,28.3 | 25/48,24/49,30/70 | 138,192,374 | 7,14,46 | 35,137,548 | 11.3,45.0,179.1 | – |
| df | vortex | 30 ms | next | 6.3,25.0,96.9 | 31.9,25.8,20.6 | 73/143,71/150,72/152 | 131,166,265 | 6,14,45 | 60,240,960 | 10.4,41.6,166.4 | 14,125,548 |

The 72 runs took 113 s excluding builds and fixture creation. All 4,536 answers
matched the host’s solo local reader for that format using the comparison harness.
Next's CPU per query at 16 clients stays below solo on this mix. DataFusion Parquet
peaks at 151 simultaneous requests, under ten per client, with 257 MiB RSS.
The largest relative deficit at 16 is DuckDB remote Vortex. A solo trace has 28
HEADs on each path including registration, but 69 GETs against current's 35.
T6 waits for four ranges serially. DataFusion shows the same four trips (143 ms
against 47 ms), even alone. Sharing banks or a link estimate between queries
would leave that dependency intact.

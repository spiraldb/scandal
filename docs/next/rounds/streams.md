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
| duck | parquet | local | next | 31.6,87.0,128.4 | 51.8,47.7,33.9 | 8/11,15/37,15/72 | 146,223,471 | – | – | – | 80,345,1280 |
| duck | parquet | 30 ms | native | 3.4,13.4,50.5 | 55.8,52.5,46.7 | 113/122,107/113,109/148 | 164,232,518 | 16,33,84 | 199,793,3184 | 11.1,44.3,177.2 | – |
| duck | parquet | 30 ms | current | 4.5,17.1,59.4 | 65.1,60.9,54.4 | 78/114,115/216,78/243 | 172,271,619 | 8,18,57 | 112,459,1832 | 14.7,58.6,235.7 | – |
| duck | parquet | 30 ms | next | 3.9,15.7,59.3 | 81.3,66.6,54.7 | 113/188,90/205,92/276 | 176,280,579 | 15,37,105 | 260,1055,4196 | 9.4,37.5,150.1 | 80,320,1280 |
| duck | vortex | local | native | 35.8,107.3,149.1 | 40.7,35.9,32.6 | 7/10,7/25,27/87 | 135,218,441 | – | – | – | – |
| duck | vortex | local | current | 43.6,103.5,143.5 | 33.7,33.8,28.9 | 8/9,10/26,25/172 | 139,229,455 | – | – | – | – |
| duck | vortex | local | next | 50.6,144.0,202.2 | 33.6,26.2,22.7 | 6/6,6/23,7/87 | 138,224,485 | – | – | – | 35,140,550 |
| duck | vortex | 30 ms | native | 6.1,21.4,72.7 | 114.5,109.1,52.7 | 64/122,67/145,70/165 | 156,233,466 | 4,7,21 | 38,153,624 | 18.5,71.8,275.6 | – |
| duck | vortex | 30 ms | current | 6.0,24.0,84.1 | 42.4,35.6,33.3 | 58/78,58/86,72/107 | 164,252,583 | 4,9,26 | 46,188,731 | 10.4,42.0,167.4 | – |
| duck | vortex | 30 ms | next | 4.1,16.4,66.1 | 44.3,39.7,30.2 | 76/114,72/119,77/118 | 159,244,528 | 6,13,39 | 85,340,1360 | 10.4,41.7,166.8 | 35,140,550 |
| df | parquet | local | native | 55.4,143.9,183.0 | 35.2,32.4,31.1 | 6/8,8/20,19/77 | 126,170,287 | – | – | – | – |
| df | parquet | local | current | 58.2,121.5,175.9 | 39.5,34.0,33.8 | 6/10,5/48,10/107 | 134,174,285 | – | – | – | – |
| df | parquet | local | next | 50.2,117.6,136.5 | 34.8,32.8,32.6 | 7/12,7/32,13/158 | 136,169,270 | – | – | – | 60,1461,7065 |
| df | parquet | 30 ms | native | 4.3,17.0,67.5 | 45.2,39.1,37.0 | 103/171,102/172,102/179 | 121,183,283 | 9,32,104 | 280,1120,4480 | 10.9,43.6,174.5 | – |
| df | parquet | 30 ms | current | 11.1,40.9,131.4 | 49.7,45.7,39.4 | 73/144,73/171,23/231 | 140,199,392 | 11,36,116 | 105,430,1742 | 10.7,42.8,175.0 | – |
| df | parquet | 30 ms | next | 7.1,26.5,98.1 | 49.7,46.7,39.5 | 56/110,56/175,55/188 | 135,169,259 | 16,52,167 | 246,1022,4104 | 9.4,36.9,147.4 | 60,1461,7065 |
| df | vortex | local | native | 49.8,123.9,154.3 | 38.3,30.4,31.5 | 6/9,7/22,30/145 | 129,170,289 | – | – | – | – |
| df | vortex | local | current | 48.2,159.7,206.4 | 30.9,28.3,26.0 | 6/10,5/14,7/114 | 132,174,246 | – | – | – | – |
| df | vortex | local | next | 60.4,196.2,286.2 | 24.1,18.0,15.9 | 6/10,4/15,8/61 | 128,157,246 | – | – | – | 14,126,551 |
| df | vortex | 30 ms | native | 8.8,33.2,106.2 | 43.8,41.2,35.4 | 54/74,55/99,67/134 | 130,165,281 | 6,13,38 | 42,168,657 | 8.3,33.2,133.0 | – |
| df | vortex | 30 ms | current | 11.2,44.0,126.2 | 37.1,31.2,28.3 | 25/48,24/49,30/70 | 138,192,374 | 7,14,46 | 35,137,548 | 11.3,45.0,179.1 | – |
| df | vortex | 30 ms | next | 7.1,27.7,107.0 | 30.7,25.8,23.3 | 41/79,39/87,39/100 | 131,175,274 | 6,17,65 | 64,256,1024 | 10.4,41.6,166.4 | 14,123,548 |

The 72-run baseline took 113 seconds excluding builds and fixture creation.
The table includes the separate 24-run Next repeat. All 4,536 answers in the
round and 1,512 in the repeat matched the host's solo local reader for the
same format. CPU per query at 16 stays below solo for Next. The busiest link
has 167 requests outstanding across 16 clients. These small files do not test
16 large scans filling their banks. Local DataFusion Parquet at 16 varied from
204 to 137 queries/s at 32.0 and 32.6 CPU ms/query. Wall time there is unresolved.

The largest relative loss at 16 came on DuckDB remote Vortex. T6 alone waited
on four serial GETs. When the exact test wins, the scan offers independent
filter inputs alongside it up to the expected exposed wait saved, pricing
even unused bytes. Surviving rows still gate decoding. Neither shared banks
nor a shared link estimate would remove a dependency present with one client.

Remote Vortex T6 fell from 172 to 114 ms on DuckDB and 143 to 78 on DataFusion.
At 16 streams throughput went from 56 to 66 and 97 to 107 queries/s respectively.
This spends four more requests per client for almost identical bytes. Current
still wins. In the solo DuckDB trace both readers issue 28 HEADs including
registration. Current also prepays 6,133,932 bytes in eight suffix reads against
467,008 for Next. Those longer tails cover 23 of Next's 61 baseline query GETs,
including all of orders and customer. Enlarging every bind to preload optional
data would charge even queries that never use it. Single-filter joins still
wait for survivors before requesting cold payloads.

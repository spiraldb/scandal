# Exposed trips

The initial window counts all bytes in flight. With an unlimited reader and
an eight-byte trip, the pull test gets eight one-byte reads instead of 100.
A winning proof or all misses keep projection out. Finer addresses put
the whole coarse read at risk. One hit in 1,000 files with 1 kB tests and ten 1 MB outputs
took 40 MB including the required 11 MB, down from 5,415 MB.

## Where the waits are

DataFusion request starts in ms after SQL submission, one client, 30 ms
and 100 MiB/s. Starts within 30 ms grouped. Registration is separate.

| Format | Query | Current | Joined | Priced suffix |
|---|---|---|---|---|
| Parquet | T6 | 5 39 72 105 138 | 7 40 | none |
| Vortex | T6 | 6 | 5 40 | none |
| Both | C6 | none | none | none |
| Parquet | C23 | 5 | 8 43 83 | none |
| Vortex | C23 | 8 49 | 6 48 85 | none |
| Parquet | T3 | 8 44 84 | 8 41 75 109 143 177 210 243 | 9 42 |
| Vortex | T3 | 11 47 85 | 8 41 75 108 141 177 210 246 | 8 42 |

C6 uses footer facts. T6 and C23 wait on tests before output, T3 also
on successive joins. Prepaid ranges remove those waits. Customer is the
first unlisted file, opened by a size-discovering suffix GET. T3 still
reads its filter then the qualifying payload. Current Parquet T6 varied
between one and five waves across runs.

Parquet learns the metadata size from the final eight bytes. Vortex needs
the postscript. Both retain data before the footer at its actual offset.
For known sizes, each file gets an equal share of the transfer left after
its peers' mandatory suffixes. Only reaching byte zero guarantees removal
of the next trip. Local files keep the ordinary suffix. The object-store
prior is 30 ms at 1 GB/s before measurement, faster than the emulator.
Lance Table::with_link and Iceberg manifests_with_link share the initial
trip across their internal files. Both Iceberg hosts supply the estimate.
SF1 Iceberg with 30 ms delay, trips / bytes including bind, current → Next.
Point 6 / 3,826,756 → 7 / 3,742,172, T1 11 / 52,760,320 → 10 / 52,335,087.
The 98,887-byte Parquet footer still splits. Answers matched.

DuckDB opens through FileHandle. Eight HEADs pin the view binds and 20
pin fresh SQL references. The HTTP filesystem opens before a positional
read can start. Reusing a validator across statements without checking
would miss replacements. DataFusion uses listing metadata directly or the
first suffix response when the Store is empty. A nonempty Store and no
listing still cost HEAD to validate before a possible hit.

## Nine queries on the streams fixture

One and sixteen clients, 30 ms and 100 MiB/s per client. Rates exclude
registration, as in streams.md. MB per client **include** it. All answers
matched the native local references.

| Host | Format | Current queries/s | Next queries/s | Current MB | Next MB |
|---|---|---|---|---|---|
| DataFusion | Parquet | 11.0 / 105.6 | 35.7 / 181.9 | 11.41 / 12.06 | 10.59 / 10.59 |
| DataFusion | Vortex | 11.2 / 151.7 | 48.0 / 285.0 | 13.64 / 13.56 | 11.91 / 11.91 |
| DuckDB | Parquet | 5.3 / 70.1 | 11.5 / 156.8 | 21.82 / 21.31 | 11.29 / 11.29 |
| DuckDB | Vortex | 6.4 / 98.9 | 11.4 / 161.7 | 17.00 / 17.03 | 12.73 / 12.73 |

DuckDB's 20 query requests per client are all HEAD. Registration reads
11.29 / 12.73 MB against current's 5.90 / 6.13. A single cold query may
overpay. DataFusion registration takes 15 requests instead of 16 with
one suffix GET and seven HEAD/GET pairs. The simulator's contexts race
at registration, so separate clients can pay for the same file.

Local DataFusion T6 ab.py CPU ratios on the slice were 0.999 Parquet
and 1.013 Vortex. Parquet requests rose from 18–19 to 27–28 for about
the same bytes. On hits_0 alone C41 sometimes waited another trip,
with median windows 2 to 3 Parquet and 3 to 4 Vortex over nine runs.
Vortex sometimes bridged a 185 kB gap.

DataFusion controls, medians of three runs, 30 ms windows starting at
the first request outside the preceding window. Times include CPU gaps.
C6 and C41 use 100 ClickBench files and T9 uses SF1. Counts exclude bind.

| Query | Parquet windows / MB | Vortex windows / MB |
|---|---|---|
| C6 | 5 / 9.88 → 5 / 9.23 | 4 / 6.55 → 4 / 6.55 |
| C41 | 5 / 15.20 → 7 / 15.15 | 7 / 17.70 → 7 / 17.25 |
| T9 | 26 / 100.50 → 24 / 97.80 | 20 / 71.17 → 15 / 65.87 |

C41 left URLHash and WindowClientWidth/Height in hits_57 until after
the tests. Counting unopened files by visits frees the shares of files
already excluded. Final runs had a late range at 12,032,573 (+45 ms),
at 37,546,539 (+54 ms), or none. The 3.62 MB of data across hits_1 and hits_57 exceeds
one 3.15 MB transfer window. Wall windows varied from 6 to 9.

## Delivery and lookups

The first window belongs to a scan across all its reads. In lookups it
is 3,145,728 bytes. Pulling another read never increases it. Landings
measure bytes per busy interval after subtracting one shared setup,
at most the stated delay. Eight equal simultaneous completions grow
the refill rate eightfold. Eight serialized on one link leave it alone.
Worker demand still caps refill. Reserve a share for every following
file before the first landing, then only for files still to open.

[Lookups2 beside this run](tails.csv) uses the same 32 warm files,
128 permitted reads and 100 MiB/s per request. Medians of three. Depth advances
on a completion, including when CPU work spans several completions.
All k cases kept two trips. Four u cases lost one trip and dict u10000 lost two. vplain and vdict
u1 would need 39–40 MB before any landing to cover an unknown hit in one
trip. Both take 4.3 MB. For dict u100/u10000 and vdict u10000,
payload requests after test evaluation crossed another completion.

DataFusion Parquet SF1 (178 MB lineitem) and 197 MB hits_78, eight
workers, ms current / Next after registration. Answers matched.
K100 selects three columns for 100 order keys. Rate shared per client.

| Delay and rate | T6 | C23 | T9 | K100 |
|---|---|---|---|---|
| 1 ms 1 GB/s |165/109|416/424|483/469|196/107|
| 100 ms 10 MB/s |5347/5034|17870/11627|10811/10398|6138/4293|

Warm lookups k100 with independent streams took 84/59 and 280/215 ms
on Parquet, 39/29 and 249/221 on Vortex.

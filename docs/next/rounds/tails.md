# Exposed trips

The initial window counts all bytes in flight. With an unlimited reader and
an eight-byte trip, the pull test gets eight one-byte reads instead of 100.
A passive page spends the remaining wait, subject to the queue's common
byte check. A winning proof, a finer layout or a history of only misses
keeps projection out. The separate offer of every column after a surviving
test is gone. One hit among 1,000 files with 1 kB tests and ten 1 MB payloads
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
Lance already parses a suffix and requests missing schema and offsets.
Lance and Iceberg's internal files do not receive the host link at plan
construction. The SF1 Iceberg point case has a split Parquet footer and
a dependent payload. Buying the whole large data file cannot pay there.

DuckDB opens through FileHandle. Eight HEADs pin the view binds and 20
pin fresh SQL references. The HTTP filesystem opens before a positional
read can start. Reusing a validator across statements without checking
would miss replacements. DataFusion uses listing metadata directly or the
first suffix response when the Store is empty. A nonempty Store and no
listing still cost HEAD to validate before a possible hit.

## Nine queries on the streams fixture

One and sixteen clients, 30 ms and 100 MiB/s per client. Rates exclude
registration, as in streams.md. MB per client **include** it. All answers
matched the native local references. TRACE_STREAM=1 logs DataFusion starts.
These are warm query rates, not rates for reopening tables on every query.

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
Vortex sometimes bridged a 185 kB gap. No local or single-file parity
claim beyond these measurements.

DataFusion controls, medians of three runs, 30 ms windows starting at
the first request outside the preceding window. Times include CPU gaps.
C6 and C41 use 100 ClickBench files and T9 uses SF1. Counts exclude bind.

| Query | Parquet windows / MB | Vortex windows / MB |
|---|---|---|
| C6 | 5 / 9.88 → 5 / 9.23 | 4 / 6.55 → 4 / 6.55 |
| C41 | 5 / 15.20 → 6 / 15.15 | 7 / 17.70 → 7 / 17.69 |
| T9 | 26 / 100.50 → 24 / 97.80 | 20 / 71.17 → 15 / 65.87 |

C41 median wall went from 263 to 273 ms on Parquet and 339 to 312 on
Vortex. Parquet therefore misses the no-extra-window goal.

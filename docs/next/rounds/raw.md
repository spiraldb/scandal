# Raw projection costs

Base 717810b0e. DuckDB already has a vector cursor. The scheduler was
also cutting the projection into vectors. Each cut rebuilt the inputs,
evaluated the projection, charged and enqueued a batch and constructed
a fresh set of exporters. Even an identity projection paid that cost.
At 100M rows that is at least 48,827 handoffs. It also made the scan
convert large run-end pages to expanded dictionary indices before
the exporter could see the runs.

Let the exporter drain each projection. Keep short handoffs for limits,
Top N and non-projection output. The scheduler can still divide work among
workers. DataFusion keeps the session batch size. Removing it cost
1.34× on RegionID with identical reads (4 calls, 326764 bytes).
Vec<u64>::extend_with rose to 17% of samples. Cast and XOR also
consumed a larger share. The experiment was reverted.

The Vortex reader and this adapter both use a reusable DuckDB dictionary
and selection vectors. Here the values array identity and presence of
a null slot key the conversion cache. A run can produce a constant.
Multiple runs fill the vector selection against the shared values.
A primitive vector borrows its buffer. A string view needs a pointer
in place of its offset and retains the backing bytes. FSST has no direct
vector arm here. Arrow export requests the declared Arrow field type
and disables buffer compaction. A plain target does not preserve an
internal dictionary as a DictionaryArray. Neither adapter promises
the host will cache every hash.

## Single file, one worker

On hits_0.vortex use
`select count(*), bit_xor(cast("RegionID" as bigint)) from hits`.
Run the example with this SQL substituted for query 32, e.g.
`python3 /mnt/nvme/sn/ab.py -- env MODES=read SCANDAL_ANSWER=a A/duckdb_native_suites vortex 1 70 "$stem" 32 -- env MODES=cursor SCANDAL_ANSWER=b B/duckdb_native_suites vortex 1 70 "$stem" 32`
where stem ends in hits_0 without the extension.

* Draining the projection cost 0.68× base CPU for the same 3 reads,
  261228 bytes and 1M rows. Both readers spent 11–13% of samples
  widening and checking dictionary codes. Reducing the maximum at
  source width with a separate negative check cost 0.90× again.
  The result was 0.90× the unchanged read arm. Both arms in this
  harness share exporter code, so the comparison pins read to the
  build before the dictionary change. With both arms on the final
  build the ratio was 1.02× (1.00–1.09).
* IsRefresh took 1.06× read (1.04–1.15). Both profiles showed the
  same flat bit unpack and host cast, with allocation and free around
  17% each way. No separate vector path justified.
* On hits_0.parquet, ResolutionWidth is Snappy PLAIN INT32. Narrowing
  to 16 bits with one range reduction cut conversion samples from
  8.4% to 3.6% and CPU to 0.95×. RegionID needs no narrowing (1.00×).
  Snappy still dominated page work. DuckDB uses a branchless decoder.
* One eight-worker pair against 717810b0e gave 0.79× CPU on Parquet
  T9 and 0.97× on Vortex C29 (no clear change). Both matched the
  stored hashes. These are whole-query CPU ratios including the host.

## Column comparisons after b0dbf31de

Ratios are cursor CPU divided by the same host's read arm. One worker,
20 alternating rounds per cell, with hits_0 and SF1 lineitem. A single
ratio means the path was unchanged. Changes were measured when made.
The two highest baseline cells also use predicates on l_partkey
(≤2007 or ≤100000). Counts and checksums match in each pair.

Use `python3 /mnt/nvme/sn/ab.py -r 20 -- CMD_reader -- CMD_cursor`.
For DuckDB use the SQL override described above, MODES=read or cursor,
two repeats (six for the two small integers). For DataFusion run
`compare one.sql table=path --partitions 1 --engines df --reps 1`
or cursor, six repeats for small integers. Set SCANDAL_ANSWER separately
to compare answers because compare exits after one query in this mode.
Each query computes count and a BIGINT XOR per field. Text contributes
byte length, dates contribute year and price contributes cents. These
are end-to-end ratios and include the consumer.

| Column | DuckDB Vortex | DuckDB Parquet | DataFusion Vortex | DataFusion Parquet |
|---|---:|---:|---:|---:|
| l_comment | 1.10 | 1.31 → 1.19 | 1.17 → 0.44 | 1.25 → 1.15 |
| URL | 1.06 | 1.17 → 1.17 | 1.08 → 0.32 | 1.02 → 0.91 |
| l_extendedprice | 0.97 | 1.00 | 0.98 → 0.98 | 0.97 → 0.92 |
| l_shipdate | 0.97 | 1.05 | 1.05 → 0.91 | 1.24 → 1.12 |
| l_orderkey | 1.18 → 0.87 | 1.04 | 1.90 → 0.63 | 1.24 → 1.20 |
| ResolutionWidth | 1.00 | 0.89 | 0.70 → 0.64 | 1.09 → 1.06 |
| IsRefresh | 1.10 | 0.81 | 0.54 → 0.42 | 1.06 → 1.02 |
| URL + RegionID | 1.04 | 1.18 → 1.15 | 1.10 → 0.39 | 1.00 → 0.92 |
| l_orderkey 1% | — | — | 0.70 → 0.75 | — |
| l_orderkey 50% | — | — | 1.03 → 0.77 | — |
| l_comment 1% | — | 1.06 → 1.10 | — | — |
| l_comment 50% | — | 1.14 → 1.15 | — | — |

* DataFusion previously expanded run ends into indices to split before
  export. On Vortex l_orderkey, 15% of samples were in buffer extension,
  another 10% in run indices and piecewise sequences. Export the page
  once and use BatchSplitStream so casts still run at session size.
  The RegionID control was 0.65× read. Vortex T9 was unchanged.
* DuckDB spent 12% of the Vortex l_orderkey samples filling run codes.
  Overwrite the surplus from a short vector store on the next run.
  T18 varied from 1.12× base in one pair to 0.89× in three further
  pairs, so there is no reliable full-query gain.
* PLAIN text lengths can use the original pages. Each full lineitem
  group combined five plain pages and two code pages. The length kernel
  keeps bounds and UTF-8 validation, skips view construction and leaves
  dictionary and sparse reads on their existing path. Parquet C28 was
  unchanged (the URL column here is dictionary encoded).
* For DataFusion Parquet l_orderkey, Vortex's AVX2 gather was 20% of
  samples. Expanding directly in the Parquet codec instead cost 1.26×
  read, so that change was dropped. Dates showed the same gather and
  spent about half the samples in Arrow and chrono extracting the year.
* Short repeated Parquet codes use the same bounded fill. A direct
  before/after URL pair cost 0.92× for 9 reads and 18485313 bytes in
  both builds. Parquet C21 cost 0.94× base. All four real queries
  matched the stored hashes. The controls measure independent ratios
  against the reader, so small differences between those ratios can
  disagree with direct A/B.
* Parquet remains over budget. URL spends about 45% of cursor samples
  in page decompression (Snappy), compared with about 31% in DuckDB's
  branchless Snappy routine. Two alternate copy loops and parquet-rs's
  decoder failed to improve it. The comment loop spends about 62% in
  Zstd. Sparse text and dictionary entries still pay for views. The
  evidence does not attribute the entire gap to external libraries.

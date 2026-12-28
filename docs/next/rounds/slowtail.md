# Join work on coarse pages

SF1, eight workers on 24–31. Three alternating fresh-process pairs per query,
median wall ms. Trunk ea340ea3c and this branch use the same DuckDB 2 library
and, for DataFusion, the SQL binding from 2658e57db in both builds.
The last three columns are a separate comparison under different load.
Native means DuckDB Vortex or the Lance 15 provider. Parquet uses Next.

| Query | Trunk | Split (pair) | Split (provider run) | Native | Parquet |
|---|---:|---:|---:|---:|---:|
| DuckDB Q26 |84|65|95|54| |
| Q29 |102|72|89|75| |
| Q50 |104|58|82|64| |
| DataFusion T11 |109|83|99|44|48|
| T2 |124|97|118|91|71|
| T16 |84|58|102|85|74|
| T22 |82|67|98|66|87|
| T18 |403|389|488|617| |
| ClickBench COUNT |10.7|10.4|12.4|4.8| |

The tested column with fewest pages sets the stretch boundaries. A fragmented
projection can stay with one consumer. For join advice the scan divides each
stretch among spare workers before testing, retaining one read and decode per
page. The divisor comes from workers and outstanding stretches including unopened files.

* DuckDB. From first pread on Q26, one thread exported at 33–44 ms then ran
  DuckDB joins and aggregation while seven sat idle. Catalog sales delivered
  285,956 of 1,441,548 rows in both plans. Even split, two threads drained most
  of this phase. Q29 and Q50 had bursts of only two workers testing or compacting
  pages. Q50 had 29 CPU samples in run decoding, SIMD and filtering under
  prepare::selected alone. The stored samples also lose CPU on all three.
  Splitting raises median local reads from 38/68/40 to 46/93/57 at similar bytes.
* Lance. Eight advertised partitions, one key page for 800,000 partsupp rows.
  T11 ran all 34 filter samples on one thread, then 37 across eight with the
  split. Both visits passed 31,680 rows. T16 had 35 of 36 samples on one thread.
  T22 tested 1.5M orders on just three pages.
  The remaining T11 tail includes one worker decoding mini-blocks for 20 ms.
  T2 spent 10–12% more CPU. The first consumer can decode a shared page while
  other selections are pending (642 outputs, 6.43 vs 7.23–11.19 MB decoded).
  Waiting for all selections would trade overlap for less decoding.
* T18 had 1,852/2,317 samples in DataFusion outside the scheduler. Its native
  loss did not repeat. COUNT becomes a constant. Cold session construction
  took five samples, warm registration through collection 3.4 ms, one 64,631
  byte manifest and no data reads. No host or lookup changes.
* Control wall ratios Q37/Q15/Q45 and T1/T6/T14 were 1.02/0.98/0.89 and
  1.02/0.95/1.00. Q45 spent 10–11% more CPU, the rest within 3% on rounding.
  Answer hashes agreed. Traces and scripts are in bench/slowtail.

# Short queries

Eight workers, fair34 binaries, three alternating ab.py pairs, warm medians.
T3 Vortex DuckDB used 150 / 168 ms CPU (current / Next). A separate
per-thread CPU timer sampled 13,755 / 14,602 PCs over 83 iterations.
Shares scaled to the pair in ms, approximate and exclusive by symbol.

| Work | Current | Next | Delta |
|---|---:|---:|---:|
| Row sets, masks and bit buffers |2.0|14.9|12.9|
| Filtering values |2.9|8.5|5.6|
| FastLanes and run ends |23.3|18.7|−4.6|
| Other Vortex |16.8|19.8|3.0|
| DuckDB and C++ |44.5|47.7|3.2|
| libc including copies |44.6|44.8|0.2|
| Scandal and remainder |15.9|13.6|−2.3|

One traced iteration from first pread in ms, excluding registration.
Customer 0–0.28 / 0–0.56, orders 3.13–7.21 / 3.49–7.49,
lineitem 14.87–26.78 / 18.51–32.06, wall 35.24 / 39.19.
Both used eight lineitem readers, 130 / 84 reads. Each query read
49.64 MB. About 4 ms CPU alone go to compress_bitmap_subset, which
walks every set bit to translate survivors into a filtered page.

The dynamic join tests explain why these queries pay for selection.
At T3 the date left 3,241,776 lineitem keys. DuckDB's bitmap left
30,519. At T17 two probes each took 6,001,215 keys to 6,088.
At T5 the order-key probe alone left 184,082. DuckDB checks the join
again. Forcing all projected integer advice inputs to primitive arrays
cost T2 1.14 and T17 1.10 of current CPU. Testing run values separately
and avoiding one redundant intersection also failed to pay consistently.

Three changes keep the coordinates and answers. BMI2 extracts the bits
at surviving positions in one instruction per mixed word, with the
portable loop on other CPUs. A consumer able to drain the whole
projection can take a fragmented stretch as one. Splitting it to fill
idle seats rebuilds ranks, cuts the same sparse bitmap and evaluates
the projection over each part. Parallelism across stretches remains.
Finite batch sizes, grouping and prefix limits retain their bounds.

A dynamic candidate filter can shrink a stretch without making the
following stretch unnecessary by position. Refill independent stretches
together within the existing admission window. Prefix and top still
advance one at a time. At T17 the number of reads fell from 164–167 to
about 100 for 54.32 MB. At T14 Next already made only 41–56 reads to
current's 126–142 for 43.75 MB. Capping joined ranges by bytes per idle
worker made T14 and T17 slower, so I discarded that experiment.

## Paired CPU / wall ratios

A is fair34 current Scandal except DuckDB Parquet T12, where A is
DuckDB's own reader. B is Next. DuckDB uses ten executions, three
rounds. T3, T14, T15, T16 and T17 after use the longer confirmation (20, five).
DataFusion uses --reps 10 without SCANDAL_ANSWER, which would run
just one iteration. T22 Vortex also has a longer confirmation
(20, five). With 18–19 reads against 25–26 at 7.13 MB it still has
a wall ratio of 1.059 (0.919–1.118), down from 1.173 at ten executions.
The wall differences are less stable than the CPU differences.

| Host and format | Query | Before | After |
|---|---|---:|---:|
|DuckDB Vortex|T3|1.100/1.129|0.989/1.039|
|DuckDB Vortex|T14|1.006/1.006|0.993/0.926|
|DuckDB Vortex|T5|1.102/1.024|1.040/0.991|
|DuckDB Vortex|T7|1.043/1.125|0.879/0.924|
|DuckDB Vortex|T17|1.098/1.100|1.025/1.041|
|DuckDB Vortex|T16|1.011/0.988|0.912/1.024|
|DuckDB Vortex|T2|1.125/1.021|0.847/0.824|
|DuckDB Parquet|T15|0.653/0.618|0.636/0.690|
|DuckDB Parquet|T12|0.948/0.850|0.852/0.940|
|DataFusion Vortex|T13|0.926/1.029|0.915/1.036|
|DataFusion Vortex|T22|0.898/1.099|0.887/1.059|
|DataFusion Vortex|T10|0.877/1.005|0.875/0.988|
|DataFusion Parquet|T22|0.701/1.018|0.687/1.009|
|DataFusion Parquet|T13|0.926/0.998|0.938/0.988|

Controls against fair34 Next, DuckDB CPU / wall, in C6, C21, C23 order.
Vortex 0.940/0.918, 0.990/0.989, 0.989/0.976.
Parquet 1.022/0.953, 0.970/0.954, 0.988/0.995.

Controls used two pairs of three executions. Vortex C6 and C21 needed
three pairs of ten with 500 ms slices to check initial wall ratios of
1.960 and 1.142. C6 reads no data and remains noisy (0.740–1.724).
T14 and T15 also use 500 ms slices after default-slice wall ratios of
1.143 and 0.290. T14 on the unchanged binaries at 500 ms was 1.004/0.920.
T22 Vortex on DataFusion remains above the 1.05 wall goal. I could
not isolate a late worker there. No price or wake changes.

26 targeted scheduler tests, both bitmap oracles and 2,000 mixed
generated scans passed.

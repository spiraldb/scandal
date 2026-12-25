# Vortex, DuckDB and Lance against the current engine

All **102 comparisons** agree on row count and both row hashes. The new engine used less process CPU on geometric mean at every worker count. The largest cost was Lance sparse projection. Returning 100 scattered rows read about **200 MB instead of 21 MB**. The only elapsed regression above 10% was the DuckDB comment filter at eight workers (+16%). No median read count increased.

| Format | CPU ratio at 1 / 8 / 16 workers | Elapsed ratio at 1 / 8 / 16 | Main qualification |
|---|---|---|---|
| Vortex | 0.68 / 0.71 / 0.67 | 0.76 / 0.84 / 0.86 | Small gaps read between spans. Peak heap rose 10% at 16 workers on geometric mean. |
| DuckDB | 0.60 / 0.59 / 0.53 | 0.68 / 0.82 / 0.81 | Large gains on sorted filters. An extra metadata block on price. |
| Lance | 0.14 / 0.15 / 0.15 | 0.21 / 0.09 / 0.08 | Many fewer requests, often much coarser output reads. The current reader also uses Tokio. |

Ratios are geometric means of new divided by current. Elapsed times are indications for this host. The CPU and physical work columns are the stronger comparisons. No reader changes. The traces implicate the comparison host, the timing of refinement and scheduling. They did not identify a small local reader defect.

## Inputs and method

Base `3e29fcfd` plus the compare changes here. The existing synthetic fixtures under `/mnt/nvme/scandal-sprint.i49MJvUK` have matching Vortex and Parquet files. These are the reduced schemas used for the scan cases. They have 6,000,000 lineitems, not the exact cardinality of dbgen. I used the existing Vortex files. DuckDB CLI 1.5.2 imported the Parquet files into one database with four threads. The new `scandal-next-lance` example `from_parquet INPUT OUTPUT` used the Lance 2.2 writer with 131,072 rows per write and a 1 MiB per-column cache. Its layout report included 184 dictionary pages in lineitem. DuckDB storage info confirmed dictionary compression on all three lineitem strings.

- `lineitem_sf1` (table `lineitem`) supplies `li_price` (price only), `vx_full` (five columns including comment), `li_dict` (return flag and line status), `vx_flag` (flag R), `vx_comment` (LIKE %regular%), and `vx_q1` (ship date through day 10471 with five output columns).
- `lineitem_sf1_orderkey` (table `keys`) supplies `vx_point` (sorted key 1500000, date and price). DuckDB `deleted` runs `li_price` on a copy of keys checkpointed before and after deleting rows with `l_orderkey % 1000 = 0`.
- `clickbench_10m` (table `hits`) supplies `cb_sorted` (EventTime in [1376636800, 1376686800)), `cb_user` (unsorted UserID 62), `cb_range` (sorted interval plus SearchPhrase google), and `cb_full` (three columns). EventTime and order key had no inversions. UserID had 99.

Built offline via `cargo +ohm -Zohm-defaults=no build --release -p scandal-next-compare` with four jobs, LTO off and 16 codegen units. The default registry sharing rejected custom-labels even after unsetting the two trust options. All files, scripts and raw results are under `/mnt/nvme/sn/bench/formats` on this machine. See `make.sql`, `suite.py`, `report.py`, `markdown.py` and `diag.py`. Example from that directory, after copying compare to scan, with the allocator settings below exported:

```sh
/mnt/nvme/sn/quiet.sh ./scan clickbench_10m.lance cb_user --workers 8 --io 8 --reps 7
./scan clickbench_10m.lance cb_user --workers 8 --io 8 --check
./scan clickbench_10m.lance cb_user --workers 8 --io 8 --engine new --trace
```

As in overall.md, the host used 4, 8 and 16 pread threads respectively. The current Lance decoder additionally gets a Tokio pool sized to the scan workers. Process CPU includes all threads. Timing starts with an open file handle and includes metadata, worker startup and recursive canonicalization. Session and runtime creation are outside. Local files were warm. D13 settings were `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000`.

Three quiet.sh invocations, each capped at 280 seconds. First Vortex and DuckDB (11 pairs), then Lance (7) and DuckDB eight-worker flag and comment repeats (31), finally diagnostic traces only. Engines alternate order. Drop the first pair of each series, pool the retained repeats and take independent medians. Fractional counts average the two middle observations. I/O includes opening the file. Separate untimed passes checked two salted sums over Arrow row bytes, captured range traces, and measured heap with `--features heap` in a fresh process per engine and case. Heap is one observation of peak live Rust allocation sizes above the pre-open baseline, including host buffers and output. It excludes allocator slack, stacks and allocations outside the Rust global allocator. Counting can affect scheduling and the wrapper can allocate before freeing on resize. This is not RSS or the scan's internal budget.

## What the traces show

Trace numbers below come from individual runs. Parallel read grouping and speculation vary. The tables use the quiet medians. Files in `trace/` are named FORMAT-CASE-WORKERS-ENGINE.err with format vx, db or la.

### Vortex

For **all 33** pairs the difference in total bytes was exactly the new trace's `bytes_bridged`. Coalescing spans covers small intervening gaps. This accounts for every increase on price, full, dictionary, flag, comment, Q1 and all four ClickBench cases. For example at one worker the five-column scan adds 168 bytes and saves 42 requests. At eight workers cb_user bridged 1,228 bytes, including 776 bytes overlapping other reads. Point lookup stayed at six reads and 192,524 bytes. No evidence of extra columns being decoded.

### DuckDB

- **li_price**, all worker counts. The new open reads offset 333459456 twice, separated by offset 332935168. The old open reads each once. This accounts for exactly 262,144 extra bytes. The catalog and free-list paths share block cells in `scandal-next-duckdb/src/table.rs` and `blocks.rs`. The comparison host's recursive `new.rs::resolve` resolves a repeated input afresh. It has no scan registry during open. This belongs to the host. The repeated block also appears in other lineitem and key traces where avoiding rereads elsewhere usually offsets it.
- **vx_point** had no median increase, but a one-worker trace read three unnecessary 256 KiB blocks. Offsets 61878272, 62926848 and 63975424 are the remaining price segments of row group 1 per DuckDB storage info. The trace marks exactly 786,432 bytes wasted. They were issued before the filter eliminated those segments.
- **vx_comment at eight workers** was +18% in the first series and +16% pooled. Both deliver 50 batches of at most 24,576 rows. The diagnostic run reproduced the gap. In 30 warm pairs, median summed worker step CPU rose from 113.35 to 129.27 ms and the busiest worker from 15.26 to 17.67 ms. Summed waits rose from 1.24 to 10.64 ms. The last worker's first output came earlier (5.49 to 4.74 ms), but the last batch arrived later (16.21 to 19.53 ms). Thus more work sits on the scan workers and they spend more time parked, while fewer reads save CPU on other threads. These overlapping waits cannot be added to elapsed time. At one and 16 workers summed step CPU fell. The trace localizes the regression to parallel scan steps and waits. It cannot separate decoding, contention and scheduling inside a step, so the underlying instruction-level cause remains open.

### Lance

The current decoder issues many individual mini-block reads. On price at one worker it makes 5,953 requests and yields one 6M-row batch. The new engine makes 47 requests and opens 46 pages. This reduces CPU and peak heap. It loses precision when only a few output chunks are needed. In `scandal-next-lance/src/mini_block.rs:174–215` the coarse leaf asks for the whole page data buffer. The index can refine it to runs. In `scandal-next/src/explore.rs:724–744` the core decides whether to refine using the candidates known during exploration. A later row filter can leave a sparse selection within an already chosen coarse leaf. This is the late refinement problem in D23.

- **li_price, vx_full, li_dict, vx_flag, vx_comment, cb_full**. All extra bytes in the one-worker traces equal bridged gaps, respectively 48, 2,837, 88, 84, 96 and 6,803 bytes. At higher concurrency the same explanation holds after accounting for repeated ranges in the current reader. For example vx_full at 16 bridged 56,213 bytes, with a net increase of 27,209 after the current reader's extra reads.
- **vx_q1**. At one worker 276 leaves opened (46 pages for each of six columns). The last partially selected pages explain 845,760 bytes beyond 100,470 bridged bytes. The largest gaps in the old reader's coverage are near the file end, including 336,832 bytes at offset 86596672. This is the tail rejected by the date filter.
- **vx_point**. All 46 key pages and two whole output pages opened. The latter reads at 1992832 and 2276608 cover 215,552 and 1,034,752 bytes. The old reader skipped 1,239,520 bytes inside those two ranges. Another 48 bytes were bridged. At 16 workers the quiet series varied from 20.10 to 25.16 MB. A repeated trace (`p16.err`) caught 11,400,192 additional speculative bytes with the same 48 leaves opened.
- **cb_sorted and cb_range**. The sorted filter scans 77 EventTime pages. The matching output page pair covers 1,305,792 bytes the old reader skips around the 50,000 rows, including 956,624 bytes at 112978560. With the string condition the unbridged excess is 1,331,392 bytes at one worker. That adds 25,600 bytes of smaller ranges. At 16 workers cb_range also marks 71,088 non-bridged bytes wasted.
- **cb_user**. The 100 matches span 76 pages. The new trace opens 229 leaves (77 UserID plus 76 each for EventTime and URL). At one worker only 113,027 of the 178,350,915 extra bytes are gaps. The remaining 178,237,888 are within the chosen page reads. At 16 workers another 695,324 bytes are marked unused beyond the bridged gaps. Faster local scans here are poor evidence for remote performance.

## Reading the tables

Pairs are **current/new**. Heap MB uses decimal units. Change is elapsed time relative to current.

## Vortex

Geometric means of new / current across cases.

| Workers | Elapsed | CPU | Live heap | Reads | Bytes |
|---:|---:|---:|---:|---:|---:|
| 1 | 0.763 | 0.677 | 0.351 | 0.711 | 1.000 |
| 8 | 0.843 | 0.711 | 0.892 | 0.647 | 1.000 |
| 16 | 0.858 | 0.672 | 1.101 | 0.687 | 1.000 |

| Case | Workers | Reads | Bytes | Heap MB | CPU ms | Elapsed ms | Change |
|---|---:|---:|---:|---:|---:|---:|---:|
| li_price | 1 | 47/16 | 7663680/7663804 | 8.55/2.34 | 22.30/16.87 | 15.42/14.68 | -4.8% |
| li_price | 8 | 47/15 | 7663680/7663808 | 8.52/8.88 | 33.67/28.59 | 4.68/4.40 | -6.0% |
| li_price | 16 | 47/14 | 7663680/7663812 | 8.08/9.71 | 47.97/40.06 | 5.68/5.20 | -8.4% |
| vx_full | 1 | 140/98 | 19653324/19653492 | 21.48/5.64 | 72.28/59.80 | 59.31/50.48 | -14.9% |
| vx_full | 8 | 140/90.5 | 19653324/19653522 | 46.34/30.65 | 124.52/104.64 | 16.54/14.04 | -15.1% |
| vx_full | 16 | 140/96.5 | 19653324/19653498 | 110.00/44.90 | 155.52/135.79 | 13.21/11.70 | -11.5% |
| li_dict | 1 | 27/16.5 | 2320252/2320294 | 20.17/3.06 | 41.27/24.25 | 37.39/22.22 | -40.6% |
| li_dict | 8 | 27/14.5 | 2320252/2320302 | 13.89/13.92 | 51.52/37.39 | 6.99/5.77 | -17.4% |
| li_dict | 16 | 27/17.5 | 2320252/2320290 | 12.99/30.88 | 79.25/50.08 | 7.33/5.67 | -22.7% |
| vx_flag | 1 | 60/60 | 9166060/9166060 | 10.87/3.00 | 50.87/32.21 | 37.60/27.06 | -28.0% |
| vx_flag | 8 | 60/46 | 9166060/9166116 | 7.86/8.56 | 57.16/46.03 | 7.97/7.06 | -11.4% |
| vx_flag | 16 | 60/47.5 | 9166060/9166110 | 6.43/27.39 | 73.01/58.37 | 7.26/7.14 | -1.6% |
| vx_comment | 1 | 58/55 | 5297732/5297744 | 6.36/2.56 | 30.73/19.48 | 21.18/16.20 | -23.5% |
| vx_comment | 8 | 58/39 | 5297732/5297808 | 5.09/7.73 | 44.20/33.54 | 6.05/5.43 | -10.2% |
| vx_comment | 16 | 58/42.5 | 5297732/5297794 | 3.74/19.91 | 57.75/43.96 | 6.07/6.10 | +0.4% |
| vx_q1 | 1 | 166/101 | 17642080/17642340 | 10.58/5.82 | 91.00/67.97 | 76.08/57.78 | -24.1% |
| vx_q1 | 8 | 166/99 | 17642080/17642348 | 51.93/32.15 | 137.30/113.23 | 18.10/15.64 | -13.6% |
| vx_q1 | 16 | 166/97.5 | 17642080/17642354 | 87.18/52.07 | 177.03/146.39 | 15.49/12.39 | -20.0% |
| vx_point | 1 | 6/6 | 192524/192524 | 0.71/0.54 | 3.81/2.24 | 3.04/1.93 | -36.4% |
| vx_point | 8 | 6/6 | 192524/192524 | 0.73/0.55 | 9.34/4.55 | 4.12/2.77 | -32.7% |
| vx_point | 16 | 6/6 | 192524/192524 | 0.84/0.56 | 18.81/8.19 | 5.58/3.62 | -35.0% |
| cb_sorted | 1 | 7/6 | 705104/705108 | 2.11/2.64 | 4.90/3.09 | 3.56/2.62 | -26.3% |
| cb_sorted | 8 | 7/5 | 705104/705112 | 2.93/3.08 | 11.25/6.04 | 3.83/3.21 | -16.3% |
| cb_sorted | 16 | 7/6 | 705104/705108 | 2.01/2.65 | 22.62/10.38 | 5.18/4.64 | -10.3% |
| cb_user | 1 | 253/183.5 | 33012864/33013142 | 28.13/2.05 | 48.10/35.21 | 23.77/21.47 | -9.7% |
| cb_user | 8 | 253/202.5 | 33012864/33013414 | 26.50/18.88 | 61.97/55.41 | 7.37/7.35 | -0.3% |
| cb_user | 16 | 253/206 | 33012864/33013488 | 24.47/11.62 | 86.32/72.24 | 8.62/8.23 | -4.4% |
| cb_range | 1 | 9/7 | 836560/836568 | 1.44/1.74 | 7.83/4.64 | 5.61/3.87 | -31.1% |
| cb_range | 8 | 9/6 | 836560/836572 | 1.25/1.75 | 12.78/6.57 | 4.47/3.56 | -20.4% |
| cb_range | 16 | 9/7 | 836560/836568 | 1.37/1.27 | 25.52/11.09 | 5.97/4.91 | -17.8% |
| cb_full | 1 | 176/101 | 23758148/23758448 | 18.74/3.35 | 58.01/45.02 | 40.42/35.28 | -12.7% |
| cb_full | 8 | 176/112 | 23758148/23759336 | 36.13/18.69 | 92.80/69.25 | 11.41/8.63 | -24.4% |
| cb_full | 16 | 176/115.5 | 23758148/23758750 | 47.90/22.89 | 139.22/103.52 | 11.33/9.28 | -18.1% |

## DuckDB

Geometric means of new / current across cases.

| Workers | Elapsed | CPU | Live heap | Reads | Bytes |
|---:|---:|---:|---:|---:|---:|
| 1 | 0.682 | 0.603 | 0.706 | 0.392 | 0.428 |
| 8 | 0.817 | 0.592 | 0.696 | 0.366 | 0.401 |
| 16 | 0.811 | 0.526 | 0.800 | 0.354 | 0.387 |

| Case | Workers | Reads | Bytes | Heap MB | CPU ms | Elapsed ms | Change |
|---|---:|---:|---:|---:|---:|---:|---:|
| li_price | 1 | 153/149 | 39858176/40120320 | 18.56/3.34 | 75.49/69.32 | 59.70/55.81 | -6.5% |
| li_price | 8 | 153/131 | 39858176/40120320 | 23.31/26.19 | 94.46/83.95 | 10.65/10.16 | -4.6% |
| li_price | 16 | 153/137.5 | 39858176/40120320 | 23.58/24.70 | 140.53/116.01 | 9.61/9.29 | -3.2% |
| vx_full | 1 | 279.5/149.5 | 73019392/53227520 | 13.49/19.30 | 250.83/240.64 | 213.16/216.37 | +1.5% |
| vx_full | 8 | 318/156 | 83111936/53227520 | 56.25/35.73 | 330.61/282.61 | 38.78/34.48 | -11.1% |
| vx_full | 16 | 324/161 | 84684800/53227520 | 84.19/60.26 | 431.06/367.36 | 27.69/25.59 | -7.6% |
| li_dict | 1 | 69.5/14 | 17969152/6041600 | 16.40/10.38 | 110.56/94.79 | 96.50/91.88 | -4.8% |
| li_dict | 8 | 62.5/14 | 16134144/6041600 | 28.32/41.19 | 128.67/108.55 | 16.21/15.18 | -6.4% |
| li_dict | 16 | 73.5/14 | 19017728/6041600 | 41.29/56.42 | 200.08/149.81 | 13.90/13.27 | -4.6% |
| vx_flag | 1 | 203/146.5 | 52965376/42741760 | 19.11/6.95 | 188.33/178.80 | 157.73/161.08 | +2.1% |
| vx_flag | 8 | 202/142 | 52703232/42741760 | 30.21/18.23 | 211.77/209.65 | 24.96/26.87 | +7.6% |
| vx_flag | 16 | 199/134.5 | 51916800/42741760 | 36.66/60.17 | 337.68/277.70 | 21.69/20.32 | -6.3% |
| vx_comment | 1 | 96/40 | 24915968/10235904 | 8.83/12.57 | 119.65/101.23 | 102.00/95.93 | -5.9% |
| vx_comment | 8 | 93.5/40 | 24260608/10235904 | 14.85/22.13 | 133.41/129.84 | 16.70/19.39 | +16.1% |
| vx_comment | 16 | 94.5/38 | 24522752/10235904 | 14.34/26.67 | 212.66/165.74 | 14.80/14.89 | +0.6% |
| vx_q1 | 1 | 347/150.5 | 90714112/54276096 | 25.19/20.78 | 265.49/252.81 | 221.61/228.36 | +3.0% |
| vx_q1 | 8 | 328.5/159 | 85864448/54276096 | 65.88/39.82 | 344.51/278.97 | 39.74/34.91 | -12.2% |
| vx_q1 | 16 | 328.5/164.5 | 85864448/54276096 | 100.71/61.20 | 466.35/371.16 | 29.26/26.34 | -10.0% |
| vx_point | 1 | 7/7 | 1585152/1585152 | 2.29/2.54 | 11.98/6.49 | 7.38/5.99 | -18.8% |
| vx_point | 8 | 10.5/7 | 2502656/1585152 | 4.16/1.80 | 27.89/12.08 | 4.22/3.15 | -25.5% |
| vx_point | 16 | 13/7 | 3158016/1585152 | 6.98/2.08 | 50.44/17.68 | 5.71/3.91 | -31.5% |
| cb_sorted | 1 | 81/7 | 20983808/1585152 | 6.86/5.33 | 113.53/14.15 | 95.41/13.46 | -85.9% |
| cb_sorted | 8 | 88.5/7 | 22949888/1585152 | 13.93/5.60 | 135.50/18.88 | 16.05/8.85 | -44.9% |
| cb_sorted | 16 | 84/7 | 21770240/1585152 | 15.45/6.77 | 225.96/26.71 | 17.86/10.27 | -42.5% |
| cb_user | 1 | 185.5/114 | 48377856/29634560 | 17.78/5.38 | 128.77/99.02 | 96.48/86.27 | -10.6% |
| cb_user | 8 | 188/114 | 49033216/29634560 | 19.05/9.20 | 145.36/117.76 | 15.67/15.25 | -2.7% |
| cb_user | 16 | 182.5/114 | 47591424/29634560 | 14.93/12.83 | 227.90/174.83 | 13.85/14.11 | +1.9% |
| cb_range | 1 | 97/8 | 25178112/1847296 | 3.51/3.08 | 141.51/14.40 | 113.22/13.39 | -88.2% |
| cb_range | 8 | 123.5/8 | 32124928/1847296 | 11.50/3.56 | 183.56/18.66 | 20.99/8.07 | -61.5% |
| cb_range | 16 | 124.5/8 | 32387072/1847296 | 14.34/2.95 | 316.34/27.19 | 20.09/9.15 | -54.5% |
| cb_full | 1 | 133/34 | 34615296/8663040 | 10.24/13.05 | 133.54/104.97 | 111.53/100.10 | -10.2% |
| cb_full | 8 | 141/34 | 36712448/8663040 | 33.94/40.44 | 165.04/123.78 | 18.93/16.76 | -11.5% |
| cb_full | 16 | 152/34 | 39596032/8663040 | 46.88/58.37 | 261.47/170.20 | 15.96/13.95 | -12.6% |
| deleted | 1 | 204/176 | 53227520/49033216 | 16.38/12.35 | 97.90/95.06 | 72.97/75.78 | +3.8% |
| deleted | 8 | 204/173 | 53227520/49033216 | 23.05/17.06 | 113.99/114.42 | 18.00/13.46 | -25.2% |
| deleted | 16 | 205/171.5 | 53489664/49033216 | 28.81/36.09 | 174.88/162.48 | 16.75/11.81 | -29.5% |

## Lance

Geometric means of new / current across cases.

| Workers | Elapsed | CPU | Live heap | Reads | Bytes |
|---:|---:|---:|---:|---:|---:|
| 1 | 0.207 | 0.143 | 0.024 | 0.007 | 1.242 |
| 8 | 0.087 | 0.153 | 0.132 | 0.007 | 1.243 |
| 16 | 0.078 | 0.154 | 0.191 | 0.007 | 1.253 |

| Case | Workers | Reads | Bytes | Heap MB | CPU ms | Elapsed ms | Change |
|---|---:|---:|---:|---:|---:|---:|---:|
| li_price | 1 | 5953/47 | 7871104/7871152 | 103.49/1.49 | 247.22/27.11 | 135.09/23.25 | -82.8% |
| li_price | 8 | 5953/47 | 7871104/7871152 | 65.78/9.52 | 341.71/37.20 | 44.75/5.13 | -88.5% |
| li_price | 16 | 5964/47 | 7896601.5/7871152 | 59.87/8.68 | 474.85/49.22 | 38.78/5.19 | -86.6% |
| vx_full | 1 | 35528/139 | 54166043/54168880 | 510.62/7.12 | 1906.07/264.25 | 1097.15/245.13 | -77.7% |
| vx_full | 8 | 35528/121 | 54166043/54222256 | 412.51/54.64 | 2120.50/318.64 | 268.97/41.81 | -84.5% |
| vx_full | 16 | 35541/127 | 54172114/54222256 | 386.26/87.18 | 2760.91/374.35 | 238.22/28.51 | -88.0% |
| li_dict | 1 | 23531/47 | 60534296/60534384 | 267.56/6.45 | 995.80/258.43 | 549.05/238.24 | -56.6% |
| li_dict | 8 | 23531/47 | 60534296/60534384 | 217.31/62.58 | 1211.30/293.29 | 180.80/38.66 | -78.6% |
| li_dict | 16 | 23542.5/47 | 60546072/60534384 | 157.96/93.20 | 1596.98/357.13 | 146.06/26.05 | -82.2% |
| vx_flag | 1 | 17718/93 | 38105484/38105568 | 123.46/3.37 | 1051.20/138.14 | 690.29/125.91 | -81.8% |
| vx_flag | 8 | 17718/84 | 38105484/38105735.5 | 122.53/37.73 | 886.58/166.53 | 188.74/22.27 | -88.2% |
| vx_flag | 16 | 17719/75.5 | 38107779/38105890 | 122.62/32.03 | 1233.89/200.57 | 184.24/15.96 | -91.3% |
| vx_comment | 1 | 11905/155 | 5563455/5563551 | 345.62/1.49 | 1110.21/49.73 | 877.06/44.14 | -95.0% |
| vx_comment | 8 | 11905/143.5 | 5563455/5563551 | 345.69/5.65 | 1150.43/69.86 | 448.39/10.28 | -97.7% |
| vx_comment | 16 | 11912/166.5 | 5566014/5563551 | 345.76/5.78 | 1416.81/105.24 | 436.75/10.06 | -97.7% |
| vx_q1 | 1 | 46833/83.5 | 85805306/86713520 | 421.09/15.18 | 1727.23/379.13 | 871.76/350.56 | -59.8% |
| vx_q1 | 8 | 46833/82.5 | 85805306/86675504 | 346.78/66.71 | 2345.17/446.72 | 369.48/56.91 | -84.6% |
| vx_q1 | 16 | 46834.5/85 | 85805854.5/86685008 | 308.68/126.77 | 3225.49/558.45 | 354.78/38.76 | -89.1% |
| vx_point | 1 | 5911/49 | 18857712/20097280 | 99.82/4.78 | 228.65/37.76 | 117.35/31.37 | -73.3% |
| vx_point | 8 | 5911/49 | 18857712/20097280 | 99.88/14.92 | 306.12/52.08 | 106.70/7.38 | -93.1% |
| vx_point | 16 | 5911/50 | 18857712/21997312 | 99.96/19.89 | 448.72/77.81 | 114.68/7.94 | -93.1% |
| cb_sorted | 1 | 10096/81 | 39960918/41273401 | 166.37/8.68 | 436.39/99.26 | 248.81/86.95 | -65.1% |
| cb_sorted | 8 | 10096/81 | 39960918/41273401 | 166.44/23.96 | 572.48/119.68 | 231.76/15.45 | -93.3% |
| cb_sorted | 16 | 10096/81 | 39960918/41273401 | 166.51/29.54 | 764.24/169.98 | 230.79/13.99 | -93.9% |
| cb_user | 1 | 10200/232 | 21057062/199301641 | 166.36/21.13 | 417.81/117.15 | 231.91/69.01 | -70.2% |
| cb_user | 8 | 10200/222.5 | 21057062/200298201 | 166.43/75.11 | 552.82/165.73 | 203.41/15.97 | -92.1% |
| cb_user | 16 | 10200/222.5 | 21057062/200280421 | 166.50/122.75 | 717.21/233.66 | 190.06/14.65 | -92.3% |
| cb_range | 1 | 20016/322 | 42660954/43999301 | 324.99/8.81 | 1285.27/114.60 | 953.65/102.12 | -89.3% |
| cb_range | 8 | 20016/317 | 42660954/44000873 | 325.05/16.89 | 1739.22/195.76 | 643.49/25.89 | -96.0% |
| cb_range | 16 | 20016/308 | 42660954/44029053 | 325.13/26.26 | 2060.45/249.27 | 604.82/19.99 | -96.7% |
| cb_full | 1 | 29610/234 | 61632406/61639209 | 499.19/5.21 | 1590.63/170.58 | 939.25/149.34 | -84.1% |
| cb_full | 8 | 29610.5/209 | 61632662/61639309 | 374.38/30.48 | 1882.82/199.06 | 251.76/24.00 | -90.5% |
| cb_full | 16 | 29613.5/202.5 | 61633972/61639335 | 290.21/49.89 | 2326.56/269.27 | 194.59/17.73 | -90.9% |

## Checked outputs

One row per distinct pair of row count and fingerprint for each case. Both engines and all three worker counts must agree within each format.

| Case | Format | Rows | Two 64-bit sums (hex) |
|---|---|---:|---|
| li_price | db, la, vx | 6,000,000 | `15286a8de6d9e1407d6b41f8d237b8c0` |
| vx_full | db, la, vx | 6,000,000 | `9e4053dbe8748789ecccb7ab0eab66b5` |
| li_dict | db, la, vx | 6,000,000 | `f1b84d7520e4dd40310b64bc9bf9c7c0` |
| vx_flag | db, la, vx | 2,000,000 | `070d78d9f79df5c0d47915fd9b67e840` |
| vx_comment | db, la, vx | 1,200,000 | `60af8ef71ed49000a4fc54eddac7a6c0` |
| vx_q1 | db, la, vx | 5,925,598 | `eaf5d1e0a1064ddd97a2b469a49157e9` |
| vx_point | db, la, vx | 1 | `e6144e88d587369a67dca276fddc9978` |
| cb_sorted | db, la, vx | 50,000 | `08681edec34420122f402ab1e0261065` |
| cb_user | db, la, vx | 100 | `fbe0ea17a87712e001497ebcbabd299a` |
| cb_range | db, la, vx | 10,000 | `702cabc210bfc8fe39cc2e1b0f5f585b` |
| cb_full | db, la, vx | 10,000,000 | `3f97598c3f126ae8d7178b7f5d894f20` |
| deleted | db | 5,940,000 | `6e2ac2368c743bbce637050348266b97` |

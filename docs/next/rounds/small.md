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

# Scattered reads

One host worker, warm catalog, 32 files of 16,384 rows. Each row has an
ordered i64, its permutation modulo 2³² and 64 bytes of text. All three
fields are projected. Positions preserve request order. Training permutes
all 524,288 rows without replacement, eight 1,024-row batches ahead.
Gather counts completed column blocks at scatter, once across subscribers.

[Physical work and times](lookups.csv) cover all 198 reader cases. Each
sample checks returned keys, including order for takes. The other projected
columns are materialized but not checked. N is Scan for predicates and full
scans, Gather for takes and training. R and S are current Scandal RandomProbe
and SortedProbe. S gets file key ranges from the catalog. P uses parquet-rs
row selection for takes and filters full projected batches for keys. V uses
Vortex indexed scans or filters. L uses Lance read tasks with indices.
Native takes group a window by file and restore key order only. Gather
delivers all three columns in request order. The Lance control for full
coverage takes every index. The Next upper bound is a plain Scan.

The page cache and file plans are warm. Open and retained footer tails
are excluded from traffic. Remote reads cost 30 ms plus bytes at 100 MiB/s
per stream. Next advances a virtual clock during idle waits. Controls use
Tokio delays. Depth counts successive non-overlapping requests, including
host serialization. Local synchronous reads complete in issue order.
The CSV counts Rust allocator calls, process peak RSS including setup, and
decoder outputs, not codec-internal inflations. Other readers do not expose
equivalent page counts. The harness and raw runs are in the bench directory
`lookups` (Ohm release, one driver with asynchronous I/O).

## Lookups

Local CPU ms or remote elapsed ms, one pass on a busy host. Entries are
1, 100 and 10,000 random hits, then 10,000 clustered positions in ten runs.
The control column picks the fastest other reader per entry. Parquet and
dict disable and enable Parquet dictionaries respectively. Vplain and
vdict use flat Vortex layouts with plain or dictionary keys. Vortex uses
the default compression strategy. Keys are unique and all present.

|Use|Files|Place|Next|Best control|
|---|---|---|---|---|
|Positions|parquet|local|2.0 · 20.6 · 31.2 · 11.6|P2.1 · P33.8 · P75.1 · P10.7|
|Positions|parquet|remote|31.0 · 42.7 · 61.5 · 42.2|P35.6 · P59.9 · P96.0 · P40.6|
|Positions|vortex|local|1.0 · 10.5 · 17.5 · 5.9|V2.9 · R36.4 · R21.8 · R18.5|
|Positions|vortex|remote|32.0 · 38.0 · 45.0 · 36.2|R35.2 · V61.8 · R55.8 · V43.3|
|Positions|lance|local|0.8 · 12.4 · 59.2 · 6.9|L2.2 · R40.9 · L95.3 · L16.7|
|Positions|lance|remote|61.2 · 95.3 · 119.4 · 66.2|L63.9 · L197.8 · L118.5 · L69.3|
|Sorted|parquet|local|4.9 · 47.4 · 66.0|S2.9 · P56.1 · S84.4|
|Sorted|parquet|remote|62.8 · 258.0 · 332.3|S66.9 · P96.7 · P94.8|
|Sorted|vortex|local|3.2 · 19.5 · 25.2|S1.5 · S28.1 · S42.0|
|Sorted|vortex|remote|64.0 · 129.8 · 138.9|V48.2 · V64.8 · S91.6|
|Unsorted|parquet|local|13.7 · 57.9 · 86.0|P80.5 · P54.0 · P64.7|
|Unsorted|parquet|remote|127.1 · 213.1 · 240.1|P95.9 · P99.0 · P109.6|
|Unsorted|dict|local|17.8 · 69.4 · 90.8|P121.0 · P126.8 · P106.7|
|Unsorted|dict|remote|131.9 · 175.1 · 231.8|P139.8 · P161.7 · P143.0|
|Unsorted|vplain|local|11.2 · 51.7 · 78.1|V209.8 · V269.9 · V359.7|
|Unsorted|vplain|remote|138.4 · 173.4 · 210.1|V160.0 · V172.2 · V221.0|
|Unsorted|vdict|local|9.6 · 47.8 · 84.3|V269.6 · V225.8 · V326.7|
|Unsorted|vdict|remote|108.7 · 185.8 · 220.1|V167.9 · V184.0 · V231.8|
|Unsorted|vortex|local|13.2 · 21.3 · 36.7|V69.4 · V82.3 · V204.6|
|Unsorted|vortex|remote|127.4 · 159.5 · 144.4|V78.9 · V81.8 · V154.4|

## Shuffled training

Epoch then full coverage, each in thousands of samples/s, bytes read per
76-byte row payload byte and peak MiB. The control maximizes samples/s.

|Use|Files|Place|Next|Best control|
|---|---|---|---|---|
|Epoch|parquet|local|260/0.03/51 · 16276/0.03/50|R557/0.08/95 · P6741/0.08/54|
|Epoch|parquet|remote|249/0.03/52 · 3085/0.03/66|R406/0.08/94 · P4687/0.08/54|
|Epoch|vortex|local|778/0.10/52 · 19247/0.10/48|R869/0.15/57 · V4644/0.15/59|
|Epoch|vortex|remote|719/0.10/51 · 5195/0.10/61|R700/0.15/57 · V3741/0.15/59|
|Epoch|lance|local|120/0.25/59 · 7878/0.25/49|L224/19.08/81 · L4162/0.30/63|
|Epoch|lance|remote|125/0.28/60 · 2635/0.25/59|L113/19.08/125 · L2856/0.30/57|

## Losses

* The largest paired local CPU ratio was Vortex sorted single key, 3.96× S
  (Parquet 2.64×). Allocation stacks showed 5,606 calls constructing Vortex
  fields, including files disproved by footer bounds. Asking the existing
  proof before layouts cuts allocations from 13,664 to 3,344, Parquet from
  11,857 to 3,763. Three pairs with `ab.py -- BASE FORMAT k1 -- EARLY FORMAT k1`
  gave 0.51 and 0.65 CPU respectively at identical reads. Vortex still
  costs 2.20× S. Giving both sides the same catalog ranges leaves 1.81×
  on Vortex and 1.54× on Parquet. Generic scan setup and evidence still
  cost work. Seven pairs on 10,000 Parquet keys gave 1.01 sorted and
  1.00 unsorted. The Iceberg result was not reproduced here.
* Distant Parquet sorted 10,000 keys used 64 requests in ten successive
  steps for 1.10 MB. P used 32 in one for 3.16 MB. Deferring payload
  and limiting how many files advance together cost more than the bytes saved.
* Training costs the most extra CPU in absolute terms. The Parquet epoch
  reads 1.10 MB once but decodes 6,336 blocks against 96 for Scan. Lance
  decodes 47,226 and makes 8.34 million allocations. Paired CPU was 2.03× R
  and 1.49× L. Next retains bytes across windows. Reusing decoded work
  across known subscribers in successive windows is the next experiment.

## Index handoff

Bind an index to a snapshot, field path, key comparison and row coordinates.
Offer the applicable equality, set or range and current candidate rows.
Expose the index's read dependencies and cost as optional plan evidence.
An ART or Lance lookup returns physical candidates per file and coverage.
A Bloom miss excludes its covered range through membership evidence.
Intersect candidates before scheduling payload, preserving deletes and order.
Retest possible hits and uncovered rows. Only an exact proof can skip a test.

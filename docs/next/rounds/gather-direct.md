# Direct gather

Batches own output slots. Blocks carry (batch, ordinal, lane) subscribers. Last arrivals enqueue ready blocks. Workers compact and scatter before delivery in announcement order. A host lends positions and pulls reads as for scan. Positions use physical rows or Directory addresses (file index × STRIDE + row). Projected values keep duplicates. Delivery::missing() lists omitted zero-based ordinals in order. Filtered lookups go through scan.

4f9323004 and 721546692 moved 1,753 lines into shared decode and reads, net +107. Scan keeps urgency and cutoffs and pays a subscriber parameter and an Arc for traffic. Joined 30d1561c9 conflicted only on pages.rs imports. Kept AggRequest and the moved decoder. Merging 1d2c953a9 also needed reconciliation in the scheduler, pages and pull tests to retain checked charges, callbacks outside locks and record pricing.

## Review of 6cf586308

* 1. The regression was real. A partial mask can trigger refinement if predicted savings exceed index bytes and wait. The review's read counts were hypothetical. Filtered scans and positions now use the same whole-page test, price record gaps at link depth and index page inputs once per attempt.
* 2, 3, 5. Only the head can borrow for a read or decode. Tests fill the bank with the head last on disk and with the next decode ready first. Eviction detaches owners before refund. A callback tries both locks. Tests land abandoned reads successfully and in error with another read flying. Both free credit before checking demand. Cached bytes count toward demand, subject to actual release at pull.
* 4, 6. A nullable refinement test selects duplicate lanes on the second page, checks flags in parent coordinates and uses a weak reference to check that the layout survives the wait and drops after delivery. Packed and nullable plans could already select lanes through the generic decoder. They missed opportunities to split. Cancellation rebuilds waits for surviving subscribers and can repeat an issued read. Tests cancel during a private read and inside a failing codec.
* 7. Failure publication, head identity and the active prefix are atomic. Each column registers a run together. A weak skip list indexes paid ranges incrementally, including enclosing reads hidden by shorter ones in the old tree. The shared scan queue still locks to choose and charge a physical read, and the link locks to update its estimate. Slot publication, ancestor declarations, eviction and per-column scatter also synchronize.
* 8. Gather uses Read, ReaderQueue and traffic statistics from scan. Worker turns and ordered pop remain separate. Tests check seat wakes, terminal codec and host panics, and credit through the last exported child, including a repeated fixed-size vector. The original code really did ignore ring. Workers already affected admission headroom by c0b61ec5a.
* 9. Use declared fixed widths until delivery, then measure output bytes including duplicates, packed bytes and largest decode per worker. Ready work, mean queued span, free bytes and host seats bound demand. No worker clock or measured CPU drain rate.

## Filtered Lance scan

7b10960e7 / reviewed 6cf586308 / repaired 92478efdb. Ohm release, three alternating rounds in one quiet session. One worker, simulated 100 µs + bytes at 3 GB/s, eight read seats. A seeded resident predicate selected 653, 32,995 and 64,892 of 65,536 vectors of 256 floats. No position hint. Median process CPU includes copies and checking row IDs in the vectors. Every position matched.

| Eight pinned full-zip pages | Reads | Bytes | CPU ms |
|---|---:|---:|---:|
| 1% | 444 / 646 / 452 | 11,370,496 / 668,672 / 4,403,200 | 6.95 / 3.95 / 4.60 |
| 50% | 8 / 8,164 / 8 | 67,108,864 / 42,255,360 / 67,108,864 | 67.6 / 316.1 / 70.5 |
| 99% | 8 / 17 / 8 | 67,108,864 / 67,092,480 / 67,108,864 | 107.4 / 1,026.7 / 106.6 |

Pricing gaps spends more bytes than single records at 1%. With column metadata unopened, all three versions read the full payload in two reads totaling 67,109,595 bytes at every selectivity. CPU was 59.4 / 57.4 / 59.8, 114.4 / 114.1 / 114.1 and 156.7 / 156.5 / 156.9 ms. The review overstates how often the scan reaches record refinement. Harness and output in /mnt/nvme/sn/bench/gdf/{filter.rs,triple.log}.

## Shuffle

The bank limits charged work with a borrowing exception for the head. Header charges that do not fit at announcement wait for admission. Layouts and decoded allocations have known size only after the codec returns. Checked splits prevent creating credit. Codec scratch, allocator overhead and queued headers still preclude a hard bound. An idle cache can retain credit on a shared bank.

At 64 MiB, eight workers, first quarter of a permutation, 5bd518bc0 revisited 1,170 Parquet blocks across 38 admissions. Of 4.12 GB read, 4.01 GB repeated across admissions and none within. 31.38 of 32.23 GB of array views came from revisited blocks, including new lanes. A wider prefix alone cut that total to 15.23 GB. Lance decoded each vector once. Of 1.65 GB read, 818 MB repeated across admissions and 2 MB within, including gaps. Widening alone barely changed request count.

The first batch samples the work, with room for read seats. Grow from the last prefix by pricing excess wire and decoded bytes plus request setup at the measured link gap. Weight by the fraction of rows in blocks with future subscribers. Bound extra rows by the work saved at measured output width, backlog relative to capacity and available memory. This prices delay in bytes. Group once per wave and pull registered addresses in physical order. Late registrations can revisit earlier offsets.

On a closed stream keep single-input pages by next announced use, evict farthest first and drop dead pages. The sparse decode covers only the selected lanes. There is no decoded cache or mapping from multi-input recipes to future lanes. With announcements open keep paid spans opportunistically. Copy across bridged gaps only when both buffers fit. Tests cover eviction order, overlapping reads, packed refinement and release of a 4,097-byte read down to two bytes.

## Race at 223945bcf

Direct / scan 4db74e479. Three alternating rounds, eight workers, 64 MiB. Local seeded quarter with all batches announced. 2,621,440 rows of text and number or 262,144 vectors. Separate simulated 30 ms lookups include open cold and repeat the same 32 positions warm.

| File | First ms | k rows/s | Read B/row | View B/row | CPU µs/row | Peak MiB charged | Cold ms | Warm ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 103 / 495 | 627 / 402 | 576 / 451 | 4511 / 3015 | 9.56 / 4.41 | 89 / 88 | 98 / 129 | 5.11 / 9.36 |
| Vortex | 43 / 46 | 1134 / 1032 | 1149 / 901 | 1148 / 899 | 5.09 / 2.19 | 63 / 66 | 71 / 104 | 1.42 / 3.17 |
| Lance | 11 / 12 | 184 / 149 | 1025 / 1026 | 1024 / 1024 | 24.29 / 26.94 | 39 / 36 | 62 / 93 | 1.09 / 2.13 |

Parquet local, 1/2/4/8/16 workers. As many concurrent callers submitted 1,024 requests of 32 positions in a burst before driving. Throughput in thousands of rows/s was 24/42/64/79/71. The 128 × 1,024 shuffle gave 76/135/213/303/335. Lookup scaling stopped at eight. Both include oracle CPU. Host in /mnt/nvme/sn/bench/gdf/scale, logs in /mnt/nvme/sn/bench/race/repaired/gd7*.

Simulated remote Lance quarter, two pairs for counts only. Direct used 81–86k reads and 36 kB/row, scan 54k and 28 kB/row. Direct still pays for smaller waves and revisiting gaps. Against 9c010f2ad on the 65,536-row local epochs, eight ahead was within 5% across formats. Late Parquet was within 5% and late Lance 10% faster. Late Vortex lost 10% in that session. A focused five-pair check (gd7prior32) found no difference there (77 vs 79 ms). In that check Parquet cold and warm lookups fell from 309 and 361 ms to 99 and 5.7 ms. Vortex and Lance stayed within 5% except warm Lance, down from 1.11 to 0.95 ms.

51 targeted tests including the gather and worker generators at 2,000 cases, two positions tests and the default build passed. No full suites, clippy or integration matrix.

### Remote vectors

### Deletes and directories

Row blocks resolve the scan's delete set and footer cells through the same subscriptions, read queue and bank as fields. Only surviving lanes reach payload. Both stored sets and Boolean flags are tested, including a file delete above a group delete and an empty result. This exercises the two representations, not every format adapter.

Directory::lazy with 1,000 files and 32 positions in distinct files opened 32 files. One 1 MiB bank, 32 footer reads and 32 payload reads. Each child rebinds object zero. Cache only root bindings to avoid aliasing file-local numbers. Later waves may reopen a file. An address beyond an opened file's physical bounds is an error.

### CPU of a local quarter

Paired quiet run, 64 MiB, 2,621,440 seeded positions. µs of thread CPU per delivered row in announce, end, turn, pull, completion and pop including conversion to Arrow. Subtract the host bell. File I/O, sleeps, verification and host scheduling are outside. One observation per point. Timers and counters cost something. Logs and instrumentation in /mnt/nvme/sn/bench/gdf/cpu (paired.prof, report.py, profile.py). Before 2959131eb, after 1bf33c938, scan 4db74e479.

| File | Workers | Before | After | Scan |
|---|---:|---:|---:|---:|
| Parquet | 1 | 4.85 | 3.19 | 2.94 |
| Parquet | 8 | 7.01 | 5.13 | 3.12 |
| Vortex | 1 | 2.41 | 1.58 | 0.90 |
| Vortex | 8 | 3.15 | 2.24 | 1.14 |

Eight workers, in the same order. Scatter includes direct block compaction and position mapping plus batch assembly. Scan prepares parts and interleaves them. The remainder includes per-position routing, slot and credit management, deferred materialization, read selection and any lock contention inside productive calls. Idle measures unsuccessful turns only. These are approximate boundaries, especially for lazy Vortex values.

| CPU µs/row | Parquet | Vortex |
|---|---:|---:|
| Leaf open and codec | 2.24 / 2.44 / 2.41 | 0.08 / 0.09 / 0.06 |
| Scatter | 3.36 / 1.26 / 0.19 | 2.42 / 1.44 / 0.20 |
| Admission | .05 / .04 / .12 | .03 / .03 / .12 |
| Idle | .020 / .022 / .006 | .004 / .008 / .002 |
| Remainder | 1.34 / 1.38 / .39 | .62 / .68 / .77 |

Use the existing (source, lane) directly. A chunked take was sorting back into source order. Primitive slices and compact text now go straight into output. Vortex interleave covers other numeric and Boolean columns. Nested types still need take. The wave shares subscriber identities. Each batch retains its own destination map.

Parquet presented 17,305 / 17,275 / 14,908 pieces to codecs. Vortex reopened 8,721 / 8,721 / 6,681 of 680 distinct inputs (0.068 / 0.076 / 0.047 µs/row in repeated opens). Parquet shared cells obscure physical page identity. Its codec returned 2.14 / 2.14 / 2.20 lanes per delivered row for two requested fields, including retries. Vortex returned exactly two despite masks covering 107 / 108 / 84 lanes. Masked-out lanes can be skipped. There is no independent CPU figure for those lanes or spin within a busy call.

With eight workers, 64 MiB / 2 GiB / 2 GiB forcing one admission in the harness only (tlimit.prof), Parquet used 4.70 / 2.16 / 1.93 µs per row for 17,271 / 5,017 / 1,310 codec pieces. Leaf open plus codec fell from 2.24 to .59 to .17. Vortex used 2.11 / 1.51 / 1.63 for 9,401 / 3,281 / 680 pieces. The last run had zero Vortex reopens. A larger bank alone leaves the first sample and subsequent widening. One wave removes cross-admission work but delays first delivery. The 64 MiB bank still admits head debt (91 MiB peak on Parquet).

Targeted tests per step included 2,000 gather generator seeds. The final generator also replays every seed through a directory with deletes. All 31 gather tests passed. No full suites or clippy.

## Soft waves and key lookups

Admission counts output once plus the larger of the hit and destination records.
Only the destinations reserve space up front. Reads pay on pull. Compact
sources, slots and scratch can overlap. No charge transfer. The next wave
waits for delivery. A failed publication releases its reservation and waits
for promotion before rebuilding. Only the head borrows. Batches, blocks and
ready work remain. Two input cost counters, block charge lists and packed
backing records are gone. A single destination pair replaces two maps.

Seeded quarter, eight workers, 64 MiB, all rows checked against the fixture.
One run per build. Counts vary with the order in which work arrives.

| Case | 5fca5f026 reads / GB | 871701bd1 reads / GB | Decoded GB | Peak charged / process MiB |
|---|---:|---:|---:|---:|
| Lance 30 ms | 154,521 / 8.08 | 15,791 / 5.83 | 0.268 both | 73 / 391 |
| Parquet local | 15,894 / 1.52 | 529 / 0.76 | 11.83 → 5.86 | 66 / 293 |
| Vortex local | — | 2,352 / 1.30 | 1.27 | 65 / 303 |

Lance process high water includes host buffers and allocator slack and grew
from 195 MiB. The bank is a poor proxy for RSS. The fresh baseline exceeds
the old 84–91k reads. The archived scan had 52,802. No fresh scan comparison.
Parquet still needs several admissions. Zstd sequences and Huffman decoding
accounted for 35% of worker samples after scatter changes.

Ohm release, /mnt/nvme/sn/bench/wave, ab.py CPU ratios. The eight-worker
loops repeat 128 batches five times, excluding fixture checks. Separate
checked quarters include verification. No timings across build feature sets.

* `bash ab base first parquet` 0.657 for admission. The initial host lacked
  Vortex file registrations. The remaining pairs enable them on both sides.
* `bash ab pre c vortex` 0.956 for scatter. Destination writes and repeated
  weak upgrades led gather samples. Waiters now index the shared wave.
  Output borrows text buffers directly. Checked Vortex exposed repeated
  publication under pressure. Deferring unfunded retries reduced publication
  from 38% to 14% of samples at identical decoded bytes.
* `bash ab b k key` 0.777 for one million clustered Parquet text keys,
  half missing. Six reads and 14,876,040 bytes both ways. All 500,000 IDs
  matched. Includes building literals. Ordered dictionary rows can use the
  existing intersection before building a second lookup over the larger
  list. The array lookup constructor dropped out of the profile.
* The 797/600 ms pair in bench/keys is for **1,024 uniform** keys, half
  missing. That gap remains. Zstd sequences took 43% and constructing PLAIN
  views 26% of fresh samples. Avoiding the views needs direct access to
  length-prefixed page values during matching.

39 targeted tests passed, including 2,000 gather seeds with and without
deletes. No full suites or clippy.

## Lance shuffle memory

In bench/wave, x.lance sim 8 64 all quarter, glibc mallinfo2 sampled
every 10 ms. MiB, before and after the store review and two copy fixes.

* Peak charged 72 → 69, live heap 134 → 119, RSS 402 → 373.
  At 400 RSS before, 240 was free inside the allocator. At 372 after,
  231 was free. One malloc arena as a diagnostic gave 205 RSS at the
  same 134 live before. No allocator settings changed in the engine.
* Separate allocation stacks for requests ≥32 KiB found 130 → 117 MiB
  live at peak. Before, 77 unzipped + 5 take + 48 queued output. After,
  58 landed + 50 unzipped + 8 other. The consumer checks and drops one
  1 MiB batch at a time. Output can queue while earlier batches finish.
  A read owns no host buffer until it lands. Peaks vary with scheduling,
  including 458 RSS with stack tracing on.
* Fixed full-zip now reserves the selected payload exactly. Its cumulative
  allocation requests fell from 593 to 255 MiB. Vortex reserves alignment
  padding on a fresh allocation. Detaching only when smaller eliminated
  256 MiB of output copies. The actual 256 MiB take remains.
* The checked heap runs issued 17,290 and 15,127 reads for 6.04 and
  5.89 GB. Link estimates vary across runs. Neither is a fixed count.
* Local eight-worker check, bash ab oldmem newmem lance, CPU ratio
  0.878 (0.800–0.902). This includes the store changes and variable
  read plans. The allocation counts isolate the two fixes.

# Direct gather

Batches own output slots. Blocks carry (batch, ordinal, lane) subscribers. Last arrivals enqueue ready blocks. Workers compact and scatter before delivery in announcement order. A host lends positions and pulls reads as for scan. One pinned visible file, projected fields, duplicate positions. Deletes with missing ordinals remain to do. Filtered lookups go through scan.

4f9323004 and 721546692 moved 1,753 lines into shared decode and reads, net +107. Scan keeps urgency and cutoffs and pays a subscriber parameter and an Arc for traffic. Joined 30d1561c9 conflicted only on pages.rs imports. Kept AggRequest and the moved decoder. Merging 1d2c953a9 also needed reconciliation in the scheduler, pages and pull tests to retain checked charges, callbacks outside locks and record pricing.

## Review of 6cf586308

* 1. The regression was real. A partial mask can trigger refinement if predicted savings exceed index bytes and wait. The review's read counts were hypothetical. Filtered scans and positions now use the same whole-page test, price record gaps at link depth and index page inputs once per attempt.
* 2, 3, 5. Only the head can borrow for a read or decode. Tests fill the bank with the head last on disk and with the next decode ready first. Eviction detaches owners before refund. A callback tries both locks. Tests land abandoned reads successfully and in error with another read flying. Both free credit before checking demand. Cached bytes count toward demand, subject to actual release at pull.
* 4, 6. A nullable refinement test selects duplicate lanes on the second page, checks flags in parent coordinates and keeps a 64 KiB layout paid across the wait. Packed and nullable plans could already select lanes through the generic decoder. They missed opportunities to split. Cancellation rebuilds waits for surviving subscribers and can repeat an issued read. Tests cancel during a private read and inside a failing codec.
* 8. Gather uses Read, ReaderQueue and traffic statistics from scan. Worker turns and ordered pop remain separate. Tests check seat wakes, terminal codec and host panics, and credit through the last exported child, including a repeated fixed-size vector. The original code really did ignore ring. Workers already affected admission headroom by c0b61ec5a.

50 targeted gather, worker, pull and reader tests including both generators at 2,000 cases, 10 core work tests and the default build passed. No whole suites.

## Filtered Lance scan

7b10960e7 / reviewed 6cf586308 / repaired 92478efdb. Ohm release, three alternating rounds in one quiet session. One worker, simulated 100 µs + bytes at 3 GB/s, eight read seats. A seeded resident predicate selected 653, 32,995 and 64,892 of 65,536 vectors of 256 floats. No position hint. Median process CPU includes copies and checking row IDs in the vectors. Every position matched.

| Eight pinned full-zip pages | Reads | Bytes | CPU ms |
|---|---:|---:|---:|
| 1% | 444 / 646 / 452 | 11,370,496 / 668,672 / 4,403,200 | 6.95 / 3.95 / 4.60 |
| 50% | 8 / 8,164 / 8 | 67,108,864 / 42,255,360 / 67,108,864 | 67.6 / 316.1 / 70.5 |
| 99% | 8 / 17 / 8 | 67,108,864 / 67,092,480 / 67,108,864 | 107.4 / 1,026.7 / 106.6 |

Pricing gaps spends more bytes than single records at 1%. With column metadata unopened, all three versions read the full payload in two reads totaling 67,109,595 bytes at every selectivity. CPU was 59.4 / 57.4 / 59.8, 114.4 / 114.1 / 114.1 and 156.7 / 156.5 / 156.9 ms. The review overstates how often the scan reaches record refinement. Harness and output in /mnt/nvme/sn/bench/gdf/{filter.rs,triple.log}.

## Open

The bank limits charged work with a borrowing exception for the head. Header charges that do not fit at announcement wait for admission. Layouts and decoded allocations have known size only after the codec returns. Checked splits prevent creating credit. Codec scratch, allocator overhead and queued headers still preclude a hard bound. An idle cache can retain credit on a shared bank.

At 64 MiB, eight workers, first quarter of a permutation, 5bd518bc0 revisited 1,170 Parquet blocks across 38 admissions. Of 4.12 GB read, 4.01 GB repeated across admissions and none within. 31.38 of 32.23 GB of array views came from revisited blocks, including new lanes. A wider prefix alone cut that total to 15.23 GB. Lance decoded each vector once. Of 1.65 GB read, 818 MB repeated across admissions and 2 MB within, including gaps. Widening alone barely changed request count. Admission, locks and pricing (7, 9) still need work. Earlier race data and traces are in /mnt/nvme/sn/bench/race/repaired.

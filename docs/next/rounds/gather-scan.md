# Gather through Scan

Four pieces in 527 lines of Rust under `gather`, plus 96 net elsewhere at 4db74e479. Counts exclude tests and the shared fixed-record change (9414c0468). No format edits.

- A queue borrows root positions. Serve the oldest request alone, then admit as many announced batches as fit with the measured row width, a second copy and the position maps.
- A window sorts (position, ordinal) pairs and runs one unordered Scan on distinct positions. Workers drive ordinary reads and turns on one pinned plan. Later arrivals wait.
- Completed windows merge compact Arrow parts with the pairs. Interleave on demand in request order, including repeats. A stalled consumer pins at most one window inside Gather. Delivered batches carry their charges.
- A map lends physical buffers on this handle. They keep their original read charge. Leave as much free as retained, skip named objects and evict to fit known demand. Each scan still plans and decodes again.

Cancel skips a sealed member at delivery. Cancelling the last retires its scan. Required failure stops pulls.
The prototype takes valid nonempty positions. For visibility, pass residuals to `Query.filter`, keep the scan's delete mask and mark unmatched ordinals missing.

## What advance notice buys

The shared Ohm harness in `/mnt/nvme/sn/bench/race/repaired` checks every byte and vector lane. At 4db74e479, 107 scan and 13 core tests passed, plus 2,000 cases each for both scan generators and the legacy generator. A separate 32-seed oracle mixed late arrivals, cancellations, reordered and dropped reads and held outputs within 64 KiB.

Three rounds in one quiet session (`flow-window.csv`), medians on 65,536 rows in batches of 1,024, 8 workers, 64 MiB, simulated 30 ms and 1 GB/s. In order of all announced, eight ahead and one at a time, decoded bytes per row fell to 169 / 775 / 4,866 on Parquet and 41 / 207 / 1,325 on Vortex. The retained input fit either way. Lance decoded 1,024 B each time but read 3,733 / 9,840 / 20,198 B per row. Its longest gap was 164 / 185 / 94 ms. A faster epoch can still starve a consumer.

Starting the head alone instead of filling the first union cut first delivery from 127 to 7 ms on local Lance and 161 to 70 ms remote (`flow-first.csv`, same settings). Remote Parquet varied between 37 and 69 ms against 46 ms together. Refinement sometimes adds a trip. With eight ahead and 256 MiB, Lance took 539 ms per epoch against 150 together. An early sparse read can leave fragments where following unions need a whole page.

## Paired with direct

Three alternating rounds against 376740874 in `flow-peer.csv`, same remote setup, all announced. Each cell gives scan / direct. CPU includes verification. Decode counts array bytes before scatter, including any backing behind views.

| File | First ms | k rows/s | Longest gap ms | Reads | Read B/row | Decode B/row | CPU µs/row | Peak charged MiB | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 69 / 63 | 643 / 521 | 13 / 32 | 3 / 8 | 11 / 13 | 169 / 632 | 0.73 / 1.32 | 13 / 14 | 48 / 45 |
| Vortex | 33 / 32 | 1,064 / 1,068 | 11 / 4 | 1 / 5 | 20 / 20 | 41 / 145 | 0.62 / 1.01 | 13 / 13 | 46 / 41 |
| Lance | 72 / 76 | 119 / 10 | 163 / 2,742 | 181 / 26,751 | 3,787 / 2,581 | 1,024 / 1,024 | 4.40 / 19.79 | 71 / 64 | 143 / 111 |

The Lance comparison exceeds the requested budget. Scan takes a fixed page whole when every gap is cheaper than another request and the page and selection fit half the bank. This avoids thousands of single-record slots. It still lets the first strip borrow and corrects underestimated allocations after decoding. Reserving another page before later reads still overshot and cut eight-ahead throughput by a third (`space-trial.csv`). I dropped that change.

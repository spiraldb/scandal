# Gather through Scan

Four pieces add 514 lines in `gather` and 46 net Rust lines elsewhere, excluding tests and the shared fixed-record change (9414c0468). No format edits.

- A queue borrows immutable root positions. Serve the oldest request alone, then seal as many announced batches as fit with the observed row width, a second copy for scanning and the position maps.
- A window sorts (position, ordinal) pairs and runs one unordered Scan on distinct positions. The host drives ordinary reads, worker turns and wakes on one pinned plan. Later arrivals wait.
- A completed window merges compact Arrow parts with the pairs. Interleave on demand in request order, including repeats. A stalled consumer pins at most one window inside Gather. Delivered batches carry their charges.
- A map lends physical buffers on this handle. They keep their original read charge. Leave as much free as retained, skip named objects and evict to fit known demand. Each scan still plans and decodes again.

A cancelled member of a sealed union skips delivery. Cancelling the last retires the scan. Required failure stops further pulls.
The prototype takes nonempty valid addresses. To add visibility, pass residuals to `Query.filter`, keep the scan's delete mask and mark unmatched ordinals missing.

## Checks

The harness in `/mnt/nvme/sn/bench/race/repaired` checks every value, including all vector lanes. Post-restart Ohm tests passed (106 scan, 13 core, 2,000 existing generated cases).
A separate 32-seed gather oracle interleaved announcements, cancellations, reordered and dropped reads and held outputs. It stayed within 64 KiB and returned all credit.

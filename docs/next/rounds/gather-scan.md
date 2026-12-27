# Gather through Scan

Open one pinned plan and projection. The host lends immutable root positions and drives ordinary reads and worker turns. An announcement wakes workers. End closes input.
Three pieces sit above Scan. A queue seals a prefix, a running window owns one unordered scan, and a completed window maps each requested ordinal to an Arrow part and row.
First serve the oldest batch alone. Then amortize sorting and opening over as many announced batches as fit with the measured row width, another copy for scanning and the position maps.
Sort pairs of position and ordinal once. Scan distinct positions, compact text views, then merge surviving positions with the pairs. Interleave one batch on demand. A stalled consumer pins at most one window in the engine.
A fourth piece lends paid physical buffers to later scans on this handle. Keep at most as much as remains free and drop them for head credit. Named objects bypass it.
The first cut accepts nonempty valid positions. Cancelling a member of a sealed union skips delivery. Cancelling its last member retires the scan. For filters use Query.filter and the existing delete mask, then return an explicit missing bit for unmatched ordinals.

## Checks

The shared harness in /mnt/nvme/sn/bench/race checks every value including vector lanes. The scan tests also cover reversed completions, read failure, cancelled tickets, duplicate positions, late arrivals, warm reuse and wakes on refund.

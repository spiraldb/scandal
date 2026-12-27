# Joined 18

Merged pushdown 2feff0540 in fb660c119. The export conflict keeps
whole batches. No change to reopening or checking local files.

## DataFusion Vortex C23

Replay the ten winning positions through Scan, one poller, eight
worker seats, up to eight pulls outstanding, every timestamp zero.
Drain ready work, refill, land oldest or newest, repeat. Both orders
returned identical positions and identical sets of physical ranges.

| Winner fetch | Reads | Bytes |
|---|---:|---:|
| Unlimited host, old | 819 | 135127040 |
| Host ceiling eight, old | 422 | 136860584 |
| Either ceiling, 4055f53b4 | 422 | 136860584 |

The unbounded ceiling divided a trip down to zero bytes. Of the old
ranges 562 disappeared, all inside larger new reads. These include
alignment holes of four bytes. Price the pull at outstanding reads
plus itself, keeping the payload and decode reservations.

No replay read was contained in a preceding read of that replay.
The seven repeats in the query were 64 KiB trailers. The key scan
retires the file and releases its scope at the last handoff. Tracing
the charged owners showed all 99 trailer allocations gone before
winner fetch opened seven files again. No inter-scan cache added.

d5d4ff7da shares a weak range index between the scan and gather
implementations. At pull, a surviving slice can supply a whole
covered input of the same revision. A made file reads once with a
slice held, twice when released. Both return all credit.

## Eight workers, Ohm release, d4f66f94e to d5d4ff7da

Three alternating pairs of C20–23, both hosts and formats. Median
C23 reads, decimal MB and CPU ms follow.

| Reader | Reads | MB | CPU ms |
|---|---:|---:|---:|
| DataFusion V | 1540 → 1065 | 670 → 703 | 1476 → 1485 |
| DataFusion P | 561 → 549 | 344 → 344 | 1921 → 1898 |
| DuckDB V | 1040 → 1019 | 593 → 606 | 1078 → 1015 |
| DuckDB P | 483 → 470 | 313 → 312 | 1560 → 1543 |

Other read and byte medians moved under 2%. V-C20 CPU rose 6% and
11% on DataFusion and DuckDB. A separate five-pair repeat gave
−1.8% and −0.2%. All 116 answers matched the stored hashes.
Samples in bench/j15plan/j18resultsfinal and j18repeat. Replay
inputs and traces in j18old, j18ids*, j18hook and j18life.

Seven targeted DataFusion checks, 90 scheduler and gather tests,
and scan, workers, heap, unnest and gather at 2,000 cases each passed.

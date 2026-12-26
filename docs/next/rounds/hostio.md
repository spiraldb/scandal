# Host reads on e22ce0a6

The example's two readers and 128 slots do not describe either SQL host.
DataFusion opens footers on spawn_blocking. The owner scan feeds Desk, a process-wide
bank of eight slots with eight persistent threads doing positional reads. Present uses
spawn_blocking per read and counts eight slots per scan.
DuckDB binds synchronously. Its first owner scan sets the query bank's slot count
to max_threads locally and starts that many threads, sharing a positional handle.
Present reads locally on the issuing DuckDB task. Remote VFS access has separate cursors.
Neither SQL host calls scandal-tokio's LocalQueue. Both queue individual reads.

## Before changing dispatch

One separate instrumented pass, mean enqueue-to-take / take-to-result µs per packet.
Depth is total queue time divided by first enqueue to last result. Park intervals
run from Idle through resumption. Bind, footer and post-transfer settlement excluded.

| Query | Duck 8 | Duck 32 | DF 8 | DF 32 |
|---|---:|---:|---:|---:|
| C2 | 43/152 | 115/498 | 40/17 | 43/37 |
| C3 | 32/45 | 22/58 | 26/21 | 25/22 |
| C20 | 45/315 | 151/2470 | 37/180 | 71/375 |
| Hits 1% | 39/256 | 172/1194 | 34/224 | 47/454 |
| LIKE | 43/25 | 113/30 | 38/15 | 38/22 |
| Q1 | 56/239 | 135/5473 | 44/189 | 141/1356 |
| Q6 | 41/57 | 32/74 | 28/30 | 28/30 |
| Q6 +5 ms | 33/5172 | 29/5210 | 30/5146 | 31/5136 |

Hits depth was 0.32/1.17 Duck and 0.26/0.33 DF. Only 7/5% of Duck's queue time
overlapped parked tasks, against 32/52% on DF. At 32 the issue-to-enqueue delay
alone averaged 580/148 µs. Both hosts do pay handoffs while workers sleep.
On C3 and Q6 nearly all queue time overlapped a park, with only one or two
packets queued at peak. Even removing that wait leaves most idle time intact.

# Host reads on e22ce0a6

The example's two readers and 128 slots do not describe either SQL host.
DataFusion opens footers on spawn_blocking. The owner scan feeds Desk, a process-wide
bank of eight slots with eight persistent threads doing positional reads. Present uses
spawn_blocking per read and counts eight slots per scan.
DuckDB binds synchronously. Its first owner scan sets the query bank's slot count
to max_threads locally and starts that many threads, sharing a positional handle.
Present reads locally on the issuing DuckDB task. Remote VFS access has separate cursors.
Neither SQL host calls scandal-tokio's LocalQueue. Both queue individual reads.

DuckDB baseline, mean enqueue-to-take / take-to-result µs, warm, 8 then 32.
C2 43/152 115/498, C3 32/45 22/58, C20 45/315 151/2470, hits 40/260 198/902,
LIKE 36/26 27/35, Q1 56/239 135/5473, Q6 41/57 32/74, delayed Q6 33/5172 29/5210.
Depth on hits was 0.30 and 1.20. Only 10% and 5% of queue time coincided with
a parked task. For C3, LIKE and Q6 over 99% did, but the maximum queue was two.
The latter pay to wake a reader for almost every packet while tasks sleep.

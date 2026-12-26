# Host reads on e22ce0a6

The example's two readers and 128 slots do not describe either SQL host.
DataFusion opens footers on spawn_blocking. The owner scan feeds Desk, a process-wide
bank of eight slots with eight persistent threads doing positional reads. Present uses
spawn_blocking per read and counts eight slots per scan.
DuckDB binds synchronously. Its first owner scan sets the query bank's slot count
to max_threads locally and starts that many threads, sharing a positional handle.
Present reads locally on the issuing DuckDB task. Remote VFS access has separate cursors.
Neither SQL host calls scandal-tokio's LocalQueue. Both queue individual reads.

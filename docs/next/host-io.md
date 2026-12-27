# Who reads, and on whose threads

Scandal starts no thread, task or timer and does no I/O. It decides how many reads are under way,
which ones, how large, and how much memory they hold. The host decides who performs them and with
what means, and states an upper limit (`Config.reads`).

## The contract (`scandal_next::scan::Scan`)

- `next_read(now) -> Option<Read>` forms one read. The first engine and the cursor only then
  look at everything that is wanted, drop what the end of the scan or a met limit made useless,
  take the first place, join its neighbours and mark them as being read. Until then a want is only a want.
- `more_reads()` invites up to that many calls. Nothing is reserved. Joining alone can turn 65 wants into one read.
- Only `next_read() == None` ends a pull round. Latch `Config.reader` before asking and wait only
  after None. A concurrent sample cannot consume that wake. Never call back into the scan from it.
- `Read::complete(now, result)` hands over bytes or an error. A required read error fails the scan.
  Dropping a read returns the parts still wanted. The cursor ignores a failure after all demand goes away.
- `seam::Load` uses the same token for a footer. Drive `step`, pull with `next_read`, then complete
  the token. Bind errors surface on the next step.

Memory is reserved when a stretch is planned, before its bytes are wanted, and not in `next_read`.
A dropped read keeps that reservation, because its stretch still waits for it.

Both async hosts use `ReaderQueue::fill` after stepping and after completing a read. It reserves
one finite batch of calls against the current `more_reads()` count. Only calls that have yet to
start count against it. Each `QueuedReader` leaves the count before looking for a read, even
when it finds none. A task that never starts gives its place back on drop. Only the scan counts
actual reads in flight. Neither host needs a separate notification to start async tasks.

## DataFusion (`scandal-next-datafusion/src/host.rs`, `files.rs`)

- Partitions step the scan on the runtime threads that poll them. They never wait for file I/O on those threads.
- Each reader calls `next_read` once when it runs. A miss ends the task.
- For local files on Linux a partition may spend one of its steps on a single
  `preadv2` with `RWF_NOWAIT`. Tokio's blocking pool finishes any unread suffix.
  Other local readers use the blocking pool for the whole span.
  Everything else: a future on that runtime which reads through the object store that the session's
  `RuntimeEnv` has for the URL (`NextTable::open_in`), and checks the version with each read.
- Limit: the larger of `datafusion.execution.meta_fetch_concurrency` and the number of partitions.
- Memory: the limit of the task's memory pool, or 1 GiB for each scan if it has none.
- The readers belong to the execution. When its last stream goes they are aborted. A blocking call
  that has begun runs to its end, and its bytes are dropped.
- If the runtime shuts down, the next partition that is polled elsewhere starts new readers there.
- Opening a table reads the first footer in the same two ways.

## DuckDB (`scandal-duckdb/adapter/src/table_scan/{next,readers}.rs`, `cpp/file_system.cpp`)

- Files are opened with `FileSystem::GetFileSystem(context).OpenFile` and read with
  `FileHandle::Read(buffer, len, offset)`, which blocks. One call to `std::fs::metadata` remains, for the
  change time that DuckDB's `Stats` leaves out.
- Local files: a pipeline task that is polled steps the scan, and performs a read itself when `next_read` has
  one. If there are more it wakes one that sleeps. Limit: the pipeline tasks of the scan. DuckDB runs no
  more of them, so this is a limit of the host and not of Scandal.
- Remote files (`FileSystem::IsRemoteFile`): tasks of a `TaskExecutor` on DuckDB's async pool, as many as
  `more_reads` asks for. A task calls `next_read` once and performs at most one blocking read.
  Further reads get fresh tasks. DuckDB limits them to `async_threads`.
- No scan waits for those tasks. A pipeline task with nothing to do returns `BLOCKED` without tasks and is
  rescheduled through a copy of its `InterruptState` when what it needs has landed.
- With `async_threads = 0` pipeline tasks read remote files as they do local ones. In a synchronous scan the
  worker reads as well, next to the async tasks, and sleeps on its thread when there is nothing left to read.
- The global state ends the executor (`CancelAndDrain`) before it lets go of its files. That waits for
  blocking reads that have begun, because DuckDB's file system cannot cancel them.
- Memory: a quarter of `memory_limit` for each scan of the cursor.
- Bind reads the first footer on the binding thread, one read at a time.

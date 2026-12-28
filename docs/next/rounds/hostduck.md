# DuckDB at 5e644ec7f
Local workers pull after Continue and Idle, keeping a handle until output or park.
Adding async local reads raised warm CPU 33–74% (async.md).
Remote tasks pull again until empty. Blocking callers help on Idle.
ReaderQueue reserves queued calls. Unbounded refill once spun (async.md).
The drain mutex covers entering and leaving submission, even for empty batches.
One bell per seat cut C23 parks from 3,342 to 275 (cursor-last.md).
Notify reaches all seats. Local reader demand picks a waiter, then reads pass it on.
Bind and device use a process clock. Pipeline steps and reads use a scan clock.
Directory cells publish discovered plans. LastFooter belongs to the old engine.

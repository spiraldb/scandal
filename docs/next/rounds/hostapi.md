# hostapi: how a host drives a scan

`DESIGN.md` section 3 has the interface. This file has the reasons, the measurements and what is open.

## Interface

- **One call.** `Worker::step(clock, max_reads)` returns a batch, reads, `Continue`, `Idle` or `Done`. The
  clock is a closure, because the start and the end of the work are both timed.
- **Reads come as a `Vec`.** One call per read costs one trip to the registry per read, which was visible
  where reads complete at once. The most urgent task needs all of them, and others may too.
- **A `Read` is owned.** It is completed once, by value. Dropping it is a failed read. There are no ids.
- **One notification**, without an argument, to everybody. A host registers before it steps.
- **The first failure ends the scan** (D35), whoever caused it, and at once unless a limit may make it
  irrelevant: a required read, a panic, `cancel(error)`,
  or the drop of the `Scan`. A host cancels with the error it met itself.
- **Everything is given to `Scan::open`.** `Advice` is a type of its own that only `Wanted::Candidates`
  takes (D36), so advice under a hard limit cannot be written.
- **`Handle::enter`** is the only way from `Scan`, `Worker` and `Read`, their drops included, into the scan.
  It ends the scan on a panic and readies whoever was woken. The field is private to `handle.rs`.
- **`Scan::load`, then `Scan::value`.** Cells hold no values, so the host keeps a loaded footer and opens
  its next scans on it. `a_loaded_footer_serves_the_scans_that_follow` parses once for three later scans.
  Page indexes and other cells inside the plan are still resolved by every scan.

A handle that is kept and never stepped may cost the others only its share of memory and lookahead. So a
worker holds nothing between calls that anybody waits for: no claimed task, no unissued read, no wakeup.
This rules out a private queue in the handle, and any scheme that chooses which worker to wake.

`next` (D37) is a hint outside that rule, because every other worker may take the same batch. It is set to
the batch whose reads the worker got last, or else to the one after its last batch. It differs from the
roles experiment in the first half. It is off for ordered, limited and advised scans.

| | before | after |
|---|---|---|
| public types in `scan.rs` / `condition.rs` | 11 / 8 | 11 / 9 |
| public methods of `Scan` | 8 | 6, and `step`, `span`, `complete` on the handles |
| fields of `Shared` + `State` | 29 + 11 | 29 + 13, and 3 in `Worker` |
| copies of the loop that loads a footer in hosts | 6 | 0 |

The count of fields includes five that other work brought in with the merges (`inputs`, `columns`,
`projected`, `starved`, `resident`). `Wake`, `ReadId`, `set_wake`, `set_resident` and the count of idle
workers are gone.

## Where later features go

- **Output expressions:** `Query::projection` becomes a list of bound expressions.
- **Aggregates:** another kind of `Wanted`, with a `Progress` that carries partial states.
- **Order by a column:** order keys beside `ordered`. They change what the smallest live position means.
- **Row addresses:** an expression in the projection, answered from a task's position.

None of them changes `step`, `Read` or the notification.

## DataFusion

A `Host` belongs to one execution of the plan. Partitions make a `Worker` when they are first polled and
drop it when they end, so the workers are counted live and nothing depends on a partition that is never
polled. The price is that a scan whose partitions start late divides its memory by too few at first.
Only streams that are being polled issue reads, at most 8 each.

The seven tests for the lifetime of streams were run against the old host as well. Six fail there, and so
does the unit test of the export. All pass here. They cover findings 3 to 7 of the review.

## What broadcasting costs

`what_notifications_cost`, in one scan of about 11 to 12 thousand steps:

| workers | host | wakes | empty steps |
|---|---|---|---|
| 1 | new | 2 to 40 | |
| 8 | new | 40 to 77 | 51 to 83 |
| 8 | old | 23 to 421 | 3.7k to 7.7k |
| 32 | new | 3.6k to 5.0k | 5.3k to 6.6k |
| 32 | old | 88 to 1,847 | 8.5k to 11.1k |

Letting each woken worker wake the next took 3.0k to 3.7k wakes at 32 workers, and the CPU time was within
5%. It was not kept.

## Reads that complete at once

`resident_scaling`, medians of wall time in ms, once with glibc and once with mimalloc. "Before" was timed
at 10:25 UTC and "after" at 14:10 UTC on b4532ec3, each with the other jobs frozen but not side by side, and
the load average had not settled at the second. So only large differences mean something. One worker was not
timed before. The two sizes are the rows of a group and of a page.

| case | workers | glibc before | after | mimalloc before | after |
|---|---|---|---|---|---|
| 128K, 16K Reads | 1 | | 102 | | 101 |
| | 2 | 71 | 75 | 66 | 66 |
| | 8 | 22 | 29 | 24 | 29 |
| | 16 | 22 | 27 | 25 | 28 |
| 128K, 1K Reads | 1 | | 228 | | 195 |
| | 2 | 187 | 209 | 113 | 140 |
| | 8 | 86 | 86 | 62 | 63 |
| | 16 | 75 | 67 | 61 | 56 |
| 8K, 8K Reads | 1 | | 117 | | 121 |
| | 2 | 70 | 81 | 86 | 74 |
| | 8 | 28 | 38 | 40 | 34 |
| | 16 | 27 | 31 | 34 | 30 |
| 1K, 1K Reads | 1 | | 269 | | 244 |
| | 2 | 212 | 180 | | 148 |
| | 8 | 90 | 72 | 74 | 71 |
| | 16 | 70 | 72 | 62 | 61 |
| 128K, 1K Lends | 1 | | 215 | | 189 |
| | 2 | 143 | 128 | | 112 |
| | 8 | 63 | 43 | 46 | 37 |
| | 16 | 42 | 29 | | 25 |
| 8K, 8K Lends | 1 | | 116 | | 112 |
| | 2 | 57 | 66 | | 63 |
| | 8 | 25 | 18 | 27 | 17 |
| | 16 | 22 | 17 | | 13 |

**Lent bytes are faster from 8 workers on. Reads of pages of 8K and 16K rows are slower with glibc at 8 and 16
workers**, by 15 to 35%, and those of 16K rows also with mimalloc, by about 10 to 20%. Between the first
timing of this interface and this one came the merges and the fixes below. Which of them costs what was not
measured. Empty cells were not recorded.


Two things made these slower at first: a trip to the registry for each read, and every completion taking
the scan lock. The first is why `step` returns a `Vec`. For the second, `Shared::complete` returns early if
another completion is certain to follow.

## Virtual time

- "tightening top k/nvme": the ratio to the best window went from 1.12 to 1.32. The best window itself
  improved from 18.33 to 16.93 ms, and waste grew from 12 to between 20 and 22 MB. Waking one worker per
  completion gives 1.19. This is a real loss for that case, and it was accepted.
- `wide_filter_study`: 1.03, 1.02, 1.00. Waste on the object store 73.8 MB, against 65.6 MB of the best.

These were measured before the last three merges and not repeated.

## Bugs found on the way

- **A task that went away hid the next one** (seeds 3005758 and 3001093). `Reads::take` remembered whose
  reads it was collecting from a run that nobody wanted any more. It then returned nothing, and the worker
  went idle with reads queued. This came with returning reads as a `Vec`. Regression test:
  `a_task_that_went_away_does_not_hide_the_next_one`.
- **Two reviews by reading** found twelve problems, and all of them were real. Each has a test that failed
  first, except that others could issue reads while a tighter bound was still being checked, which is fixed
  by reading only.
  - A dynamic predicate was substituted inside its own inputs, which could drop rows that qualify. This was
    in `scandal` too.
  - A failure behind the first batch, or beside another read of the same task, was not told until the rest
    had arrived. A task that waits now stops at the first input it cannot do without.
  - The end closed the registry in a second step, so reads could be given out after it. Reads dropped after
    the end notified again. It is one step now and the last notification.
  - Evicted values were destroyed under the scan lock. A completed read built an error for nothing.
  - A read could lose its memory charge between leaving the queue and reaching the host.
  - Metadata on its way did not count, so a host that lends could have a whole directory queued. A cell now
    counts from when its bytes are asked for, once, however many wait for it.
  - A batch of several groups was only withdrawn if one table excluded all of it.
  - A host with one reader got an optional read before what had just arrived could make it unnecessary.
- **Metadata was evicted for nothing** (seeds 10293, 1053202, 1054099). The target grew to the whole
  memory, and admission trimmed kept values to reach it. They are now trimmed only for one region.

## Changes to the oracles

- With `twins`, two columns made of the same bytes, metadata may be parsed once for each (seed 2002354, the
  same on `scandal-next`).
- The cap on steps in the threaded oracle counts only steps that did something. Empty steps have a bound of
  their own, `2 * workers * (1 + busy + reads)`. Many tiny groups with a broadcast each exceeded the old
  cap without a livelock (2004906, 1044236, 1058086).
- The naive host has a wall limit of 300 s, the others 60 s. Seed 12928 is only slow there.

## Loom

There are 14 models. A task that is parked while an input fails is readied exactly once, and ignoring the
failure when it is parked fails two models. Removing the unlock or the notification in `complete` fails three models. Skipping the lock although a task
was readied fails one. **A third break is not caught**: returning early when any other read is in flight,
itself included. There is no model for it. The argument is a comment in `Shared::complete`.

## Open

1. **Broadcasting costs one empty step for each sleeper and event.** A host with its own threads could be
   told how many workers have something to do. DataFusion would ignore it.
2. **The estimate of the link.** On a device much slower than the preset, 3 GB/s is never replaced and the
   latency is overestimated, so the target reaches the whole memory limit.

## What was run

On b4532ec3:

- `scandal-next`: 104 unit tests, 5 address, 1 scaling and 9 simulator tests pass. `a_chunk_that_describes_itself`
  stays ignored (D23).
- Parquet, Vortex, DuckDB, Lance, DataFusion and compare tests pass. `scandal-next-compare` was not run on
  files.
- Loom: 14 of 14, and the log check passes.
- Oracles, 20,000 cases each from seed 6,000,000: with threads and with the naive host all pass. The simulated
  one passed 19,984. The other 16 hit the wall limit of 60 s in a run that overlapped a freeze of the machine
  of 80 s, and pass when repeated (6011600 to 6012299, 700 of 700).

Not on b4532ec3:

- The unit tests of `scandal` (999 pass) ran on the last change to that crate.
- The expression tests of `scandal-datafusion` (12 pass) ran before the snapshot fix, and not since.
- The studies of virtual time and `what_notifications_cost` ran before the last merges and the fixes.

`groups_under_one_table_cost_the_same_each` compares wall times. It failed twice under load and passed 6 of 6
alone.

## An accident

`quiet.sh` freezes every process whose directory is in an agent's worktree. Started from this one it froze
itself, and the other agents' jobs stayed frozen from 10:25:30 to 10:35:22 UTC. The stuck processes of this
worktree were killed by id, and a line was added to `/mnt/nvme/sn/freezes.log`. It has to be started from
another directory.

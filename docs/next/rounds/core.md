# The core alone: one owner, measured behind one lock

**The single lock fails both stop rules of D51 by a wide margin. The owner is correct and stays as the check for
what replaces it.** At 32 workers the scan keeps 31 to 35% of the unscheduled work on the dictionary shape (the
rule asks for 85%), and the lock is held 1.1 to 6.5 µs for each job that crosses it (the rule allows 0.3 µs).

## What is built

`crates/scandal-next-core` (ngates/sn-core): `no_std` with `alloc`, no dependencies. `Owner<J, V, E>` moves
jobs, values and errors that it never looks at, in four transitions (`step`, `report`, `arrive`, `end`), and
`audit` computes every index again from the jobs, their wants, the runs and the flights. Entries, runs and
indexes are private to `src/table/`; a job carries the keys under which the indexes hold it, and one operation
re-places a job by asking the pure answers of `src/answers.rs` that `audit` also asks. `Bank` holds memory,
device slots and the order of delivery of the scans that share them. 1,808 lines without tests and comments.

## Checks

- `cargo +ohm test -p scandal-next-core`: 27 tests of the core's author (every order of the events of nine
  small scans, five scans with shared values, eleven single-order rules) and the scenarios of the independent
  author merged from ngates/sn-scenarios (58 scenarios, random scans). Each step is followed by `audit`.
- Planted mistakes: the independent author planted 15 in an earlier version, all caught. The core's author
  planted one by hand (the wake comparison), caught. The script of one mistake per index and per branch is
  not written.
- Not checked by the driver: that a batch that rechecks is judged again before its reads are issued (only one
  test of a maker asserts it).

## The lock

`examples/lock` puts the real transitions behind one mutex and runs the shapes of `rounds/onelock.md` as
jobs: workers report and step in one section, charges give themselves back outside it, reads land either in
the caller's own section (`local`) or through one device thread (`io`). `raw` is the same private work with an
atomic cursor. One session under `quiet.sh`, three timed runs and one traced run for each cell, packets of 1
and 2 ms. The session ended at 122 s, so More, Files at 32, and 16 and 64 workers are not measured.

Kept, in % of raw:

```text
shape  w | local 1ms  local 2ms |  io 1ms  io 2ms
Large  1 |    95.6       94.3   |   95.1    95.3
Large 32 |    41.2       43.1   |   25.1    24.1
Small  1 |    96.8       96.9   |   96.3    96.4
Small 32 |    49.4       51.4   |   31.8    33.8
Dict   1 |    93.5       93.1   |   92.3    93.2
Dict  32 |    31.1       34.5   |   16.7    17.2
Files  1 |    43.0       43.1   |   42.7    38.2
```

Lock held for each job crossing (`h` = held / (tasks taken + reports)), and for each batch:

```text
shape  w | h, µs      | held per batch, µs | held, % of time | workers waiting, %
Large  1 | 2.3 to 2.5 |  6.6 to 9.8        |  5 to 7         |  0
Large 32 | 2.6 to 4.4 | 10.3 to 17.7       | 55 to 67        | 64 to 74
Small  1 | 1.4 to 1.9 |  5.4 to 7.5        |  3 to 4         |  0
Small 32 | 2.6 to 4.2 | 10.3 to 16.7       | 57 to 64        | 59 to 67
Dict   1 | 1.8 to 2.0 |  8.8 to 10.1       |  6 to 7         |  0
Dict  32 | 3.7 to 6.5 | 18.3 to 32.5       | 66 to 79        | 70 to 79
Files  1 | 1.1 to 1.5 |  6.7 to 9.1        | 52 to 68        |  0
```

Where the time goes, with private work switched off (one worker, warm, not under `quiet.sh`): 4.7 µs for a
Large batch, 1.1 µs for a crossing. A report costs 0.83 µs, a step that issues reads 0.33 µs for each run, a
step that takes jobs 0.44 µs for each task, an arrival 0.09 µs for each run, an output 0.35 µs. In a sampled
profile of that run, inserting into and removing from ordered trees is 41% of the samples (the queue of runs
and the index of their places are 26%), allocation and copies about 23%, and answers computed again most of
the rest. A Large batch costs 23 tree operations, 16 of them for its four runs.

The herd (63 sleepers and one new ready job) is not measured. The `herd` mode exists; one run outside a quiet
session gave 9 wakes for each batch at 64 workers, which is not a result.

## What does not work

- The cost above. The unit of every index is the run, while everything the owner decides is true of a filing;
  a batch twice as wide costs about four times as much to tie and to launch. The review in
  `target/review-core.out.md` lists this and nine further findings; none is repaired.
- A new first offer wakes every sleeper, and a report and the step after it are two transitions, so the
  reporter's own take is not netted against its wake.
- A maker's standing is computed by walking its users, and chains of makers stop at 16.
- The bank counts ended scans when it shares slots.
- `docs/next/one-owner.md` still describes `Teller::give` and `slot`, which are gone (`fly` takes a slot and
  memory in one decision), and its numbers for the lock are expectations that this round refutes.

## Where things are

`examples/lock/{main,shape,shell,sample}.rs` and `report.py`; `LOCK_DRY` switches private work off,
`LOCK_SAMPLE=<file>` samples the program counter with frame pointers. Results in `/mnt/nvme/sn/bench/core/`
(`run1.csv`). The answer to what replaces the lock is `docs/next/queues.md`.

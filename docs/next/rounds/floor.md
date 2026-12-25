# The floor of keyed work

`crates/scandal-next-core/examples/floor`, at 3c61c5b5 and after. It answers `docs/next/queues.md`: what does a
scan keep of its private work when every read and every piece of work is a keyed entry, behind rings of packets,
with roles fixed by hand and no policy? **At 32 workers with a device thread it keeps under 95% on Large, Dict,
More and Wide, so the bar is missed.** At 16 workers on one memory node it keeps 97 to 98% of resident Large, Dict
and More and 94% of Wide. A ten-row resident file keeps 83% as five entries and 92% as one piece of work.

## What is built
- **Shapes** as descriptions (`shape.rs`): the five of `rounds/onelock.md`, **Wide** (105 columns; a filter on
  one keeps 1% with matches in every page; each column is read, opened for 8 µs and decoded under the mask for
  2 µs; 318 entries and 1.1 ms a batch) and **Whole** (the ten-row file as one piece of work that asks for its
  two reads while it runs; 3 entries).
- **Keys** (`block.rs`): every piece and read is an entry with a key, either all entries of a region in one
  block (one allocation, one lock; `block`) or a block for each key (`each`). An entry counts its unmade inputs,
  a block is queued when something in it is ready and its seat is free. An input in the asker's own block is
  found by its declared position and its key is compared there. Reads are also entered by extent in a table of
  their object (`reads.rs`); a file that is one region has no table but its block. Dictionaries live in a block
  of their group of eight batches and are asked for by key across blocks.
- **No keys** (`bare.rs`): the same work as a job that counts the reads it waits for, in the same pipeline.
- **Pipeline** (`pipe.rs`): a frontier with a window, rings of packets for I/O, landings and work, a device
  thread that lands up to 16 reads at a time, ordered output with the registry of live scopes, an event count.
  Roles: `keep` (a worker runs what it makes) or `split` (frontier, 2 I/O, rest work; each falls back to the
  others' queues when its own is empty). A packet is a millisecond of batches.
- **Control**: the same private work, positions from an atomic counter, nothing shared.
- **Measures.** Private work is a counted number of steps that reads no clock (438 a microsecond), run by one
  function that is never inlined. Each scan reports wall time and the nanoseconds its threads were on cores
  (`/proc/thread-self/schedstat`). Kept = control / variant, medians of 5 or 7 scans alternating in one process.
  Every scan checks that each batch comes out once with the value the description gives, and reads and bytes.

Not built: the bank, the lattice, splitting of regions, failures, retries, the rule of choice, shared reads
(no shape asks for one extent twice; a hit is in the micro table only).

## Results (quiet sessions of 21:13 and 20:42 UTC; others busy on 0.1 to 0.4 and 1.5 to 2.0 of 32 cores)
Kept in %, time on cores | wall. "Over" is on cores, µs a batch above the control, keyed and (unkeyed).
```text
                       keyed          unkeyed        over µs        entries locks wakes allocations (keyed)
32 workers, device thread, split roles (33 threads on 32 hyperthreads, two memory nodes)
Large                91.6 | 89.4    94.2 | 92.7    12.9  (8.6)        6     13    1      2.7
Small                94.7 | 97.1    96.5 | 97.9    10.9  (7.0)        6     13    1      2.8
Dict                 88.8 | 96.1    94.7 | 104     17.7  (7.9)        7     22    1.1    5.7
More                 84.1 | 79.4    89.5 | 86.1    26.8 (16.6)        9     21    3      4.3
Wide                 76.9 | 74.5    93.8 | 96.5     346 (77)        318    223    2.1   18.9
32 workers, resident, kept by its worker
Large                94.5 | 86.5    99.9 | 97.2     8.1  (0.2)        6     13    1      1.2
Dict                 93.8 | 90.7     100 | 94.4     9.3  (0.0)        7     19    1.1    3.5
More                 93.3 | 94.7    99.7 | 99.7    10.3  (0.4)        9     21    3      1.2
Wide                 90.9 | 93.1    99.2 | 101      117  (9.1)      318    221    2      3.0
Files, 181 a packet  82.9 | 79.0    97.9 | 93.5    1.22 (0.13)        5     10    2      1.0
Whole, 181 a packet  92.0 | 81.1    99.3 | 91.2    0.52 (0.04)        3      2    0      1.0
16 workers on memory node 1, resident, kept by its worker
Large                97.8 | 99.9     100 | 96.4     3.2  (0)          Dict 97.2 | 99.1   More 96.9 | 93.5
Wide                 94.2 | 99.8    99.4 | 99.7    71.3  (6.8)        searching inputs by key instead: 91.1
Files / Whole        82.7 | 88.1 and 91.9 | 90.7    unkeyed 96.9 | 103 and 98.6 | 97.7
16 workers on node 1, device thread, split roles
Large 94.6 | 96.8 (unkeyed 98.3)   Dict 93.9 (98.2)   More 93.3 (94.0)   Wide 90.3 | 92.6 (96.8)
```
- **One block for each key** (first session, before the fix below, so only the counts are firm): Wide 2,216
  locks, 317 wakes and 1,306 allocations a batch, and it kept 8%; Large 42 locks, 5 wakes, 21 allocations.
- **A join** of 105 inputs is one queueing of its block in any order: 2 wakes a Wide batch when resident.
- **Files handed to I/O workers** (split roles) instead of kept, by files in a packet, keyed (unkeyed), on
  cores: 181: 73.0 (85.8); 64: 66.1 (79.4); 8: 31.4 (32.1); 1: 4.3 (4.5). Kept by its worker: 82.9, 79.4, 64.9,
  19.6 (unkeyed 97.9, 95.9, 83.4, 22.9). The hand-over shrinks with the packet and is the pipeline's, not the keys'.
- **Single transitions**, ns, one thread on node 1 | 32 threads, each on scopes of its own:

| | Files | Large | Wide |
| --- | --- | --- | --- |
| open a region: allocate, key every entry, ask inputs, first turn | 377 \| 676 | 456 \| 822 | 7,172 \| 13,823 (23 \| 43 an entry) |
| the same with a block for each key | 1,353 \| 2,583 | 2,262 \| 3,415 | 78,984 \| 162,072 |
| first ask of a read by extent | 11 \| 26 (in its block) | 80 \| 38,871 | 79 \| 2,725 |
| a landing that makes work ready | 48 \| 73 | 42 \| 96 | 52 \| 114 |
| a hit by key in its own block, through the lock | 49 \| 85 | 48 \| 87 | 110 \| 271 |
| a hit in one block that all threads ask | 45 \| 9,436 | 45 \| 1,334 | 74 \| 1,102 |

## Causes, in the order found
1. **The first session's timings were void.** `quiet.sh` did not freeze two new worktrees: 16 to 31 cores were
   busy and the control took 209 µs for a 133 µs batch. Since then work is counted steps and time on cores is
   reported beside wall time.
2. **An inlined work loop was 2 to 5% slower or faster by its place in the code.** The unkeyed pipeline seemed
   to cost 2.5 µs a Large batch; with the loop out of line it costs none.
3. **My pipeline handed reads to the device one at a time**: a global lock and an unpark for each read, 4 µs a
   read at 32 threads, in the unkeyed pipeline too (Large 89.8%, Wide 73.2%, and Wide keyed 35.5%). Now a
   packet's reads are submitted together. The table above is after that fix.
4. **Stages still cost without keys at 32 workers with a device**: 7 to 17 µs a batch (Large 94.2%, More 89.5%
   on cores), none when resident. A batch crosses 1.3 to 2 packets and a worker sleeps 0.05 to 0.2 times for it:
   the floor wakes a sleeper for every packet and has one device thread on a machine with no free hyperthread.
   That is the rule of choice's to fix (D61: woken at the low mark, not for each packet), not the keys'.
5. **Every transition costs twice as much with 32 threads on two memory nodes as with 16 on one**, although
   nothing is shared in the micro table, while the control's loop loses nothing. So the keys cost 3.2 µs of a
   resident Large batch at 16 workers and 8.1 at 32.
6. **What the keys are made of at 32 workers is not separated yet.** Every batch writes the tables of reads of
   its column objects, which all workers share. A third session without those tables is queued; until it has run,
   their share is a guess. In the design only workers in the I/O role touch such a table, once for a packet.
7. **Wall time falls below time on cores** on files at 181 a packet (Whole 92.0 | 81.1). Not explained: the
   guess is the window of two packets a worker, which stalls all when one worker loses its core. The third
   session runs it with sixteen.
8. **Thirty-two threads on one lock.** When all threads do nothing but ask one block (9 µs a hit) or the four
   tables of Large (39 µs an ask), a `Mutex` hands over through the kernel. No scan asks at that rate, but a made
   value must be readable without its block's lock, and a table of reads must not be one for a whole column.
9. **Searching for an input by key** inside a block of 318 costs 42 µs a Wide batch (94.2 to 91.1%).

## What follows for the design
- One block for a region, counted joins, inputs by position, a small resident file as one piece: kept.
- The bar of 95% at 32 workers with a device is missed by 3 to 18 points, and by the unkeyed pipeline by 1 to 6.
  What is left to the keys at 32 workers with a device is 4 to 10 µs a batch (3 to 6 points) on Large, Dict and
  More, and 17 points on 105 columns, where 318 entries cross stages. No change to the design is made for it here: the role
  rule (D61) and I/O-owned tables come first, then these shapes are run again on the real core.
- Run: `floor <variants> <repeats> <shapes> <workers> [packets]`, `floor micro 1,32`, `report.py` on the lines;
  sessions are `/mnt/nvme/sn/bench/core/floor*.sh`, their lines beside them.

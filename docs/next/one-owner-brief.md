# Brief: a core in which these bugs can't be written

The owner's instruction: "If you keep finding errors like lost wake ups etc, you need to think of the architecture and APIs rather than fiddly fixes that will have a really long tail. Make it harder, ideally impossible, to be wrong in the first place."

Reviews found dozens of defects of few families: lost or empty waits, failures nobody hears, demand counted wrongly, reads issued for work that is gone or not yet published, memory charged twice or never. D48 answered with a better protocol (waiters, epochs, inboxes, failure lists, a gate at dispatch) and a Loom model to prove it. The model and two critics kept finding holes. That protocol is stopped.

## The shared cause

State that belongs together is spread over about four mutexes and thirty atomics (`scan.rs`, `reads.rs`, `resolve.rs`, `ledger.rs`), and workers look at it, let go, and act on what they saw. So each fact must be announced to whoever looked before it changed. Every wait, wake, epoch, count and flag exists to repair that.

## Hypothesis to work out and to attack

1. **One owner.** All state of a scan that more than one worker can see is one plain struct with no lock and no atomic inside. It changes only in `&mut self` transitions: events in, work out. One mutex around it, in one small shell, is the only synchronization there is.
2. **Work is a pure function of what it owns.** A worker gets a value that owns everything it needs (plan nodes, rows, a snapshot of advice, bytes, opened values) and gives a value back. It has no handle to the scan, so it can't look and then act, register, wait, or keep a claim. A thing is either in the core or out with one worker, by move.
3. **Waiting is data.** Work that lacks inputs comes back as itself plus the list of what it lacks. The transition that takes it back looks each one up and either readies it or files it, with nothing in between. There are no wakes inside the core; what is ready follows from the state, and an index that makes this fast can be recomputed and compared at any time.
4. **A failure is a value** in the place where the data would be. Nobody gets at the bytes without meeting it.
5. **Demand and memory follow ownership.** What is wanted is what waiting work names. What is charged is what the core and the work out hold, by one type that can't be made without a charge.
6. **The host's edge is level triggered**: idle means "nothing for you at version v", and waiting for v to pass can't miss anything.

## What it must survive

- Cost. Earlier measurements (BOARD.md 227-228, 466, 606-652; reviews/primitives-critique.md 95-129): per-page work under one lock was fatal with 1K pages and 32 threads; per batch or run it was not. So the core must see batches, runs of leaves and shared cells, never private pages. What crosses the edge per batch, how long is the lock held, what at 64 workers?
- Latency. Evidence prunes reads that are queued but not issued. Discoveries in the middle of a walk (`More`) go through the core. How many extra crossings?
- The goals that stand: declarative synchronous formats, late reads of projected columns (D47), shared budget and device over scans (D44), ordered and limited output, dynamic filters, prunes that never cost more I/O or stalls, no futures in the core, hosts that drive.

## How it is judged

By the table of all past defects: impossible to write, caught by one check in one place, or still possible. And by size: it must delete more than it adds.

## What the lock costs (`rounds/onelock.md`)

A toy core with one mutex, tiny batches (16K rows, 100 µs of work) and one reader, against the same work behind an atomic counter with everything ready. Throughput kept at 16 and 32 workers:

| Shape | One item per crossing | Four items, resident reads answered in the crossing | Parts of the scan with an owner each |
|---|---|---|---|
| 1K pages in 128K groups | 68 / 40% | 97 / 88% | 98 / 91% |
| 120K row pages | 87 / 76% | 99 / 98% | 97 / 102% |
| Shared dictionaries | 55 / 31% | 92 / 59% | 97 / 89% |
| Inputs found on the way | 54 / 25% | 91 / 57% | 95 / 86% |
| 10,000 files of ten rows | 2 / 2% | 7 / 5% | 37 / 32% |

How to read it. The control is an ideal nobody reaches: at 32 workers it stands for some 58 GB/s of decoded data. The present engine, with its finer locks, was slower than the toy core in every cell and gained little from workers (5.5 to 13.6 thousand batches a second from 1 to 16 workers and 11.9 at 32, where the toy core went from 7.2 to 82 and 88). It decodes real arrays and the toy doesn't, so only the slope says something: fine locks did not buy scaling.

What follows for a design:
1. One item per crossing is out. A worker takes and returns a packet, sized by expected work (rows, bytes), never by count of files or pages. Small files are explored many at a time.
2. A read that can be answered at once is answered in the crossing that asks.
3. The owner must be able to be one of several, each for a contiguous part of the scan, with nothing shared but the budget and the device. Whether that is needed at first is open; that it stays possible isn't.
4. Hold times grow from 0.2 to 1.7 µs under contention, as the state moves between cores. Keep it small and dense.

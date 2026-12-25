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

# Brief: queues, adaptive workers and keyed work

## Requirements from `owner.md`

- Explore just enough to keep I/O fed, and issue just enough I/O that execution never stalls waiting for I/O, without working so far ahead that work is done before pruning or limits show it was unneeded. Model execution as adaptive queues where workers choose between exploring the frontier, CPU work and I/O work.
- Base worker stage selection on adaptive queuing theory to keep queues small while always populated.
- Workers keep the same role across consecutive turns (for example, 2 I/O workers, 1 frontier worker and 8 CPU workers in steady state) to minimize work stealing and contention (BtrBlocks/AnyBlob section 4, Umbra).
- Adapt worker choices to live queue lengths and drain speeds.
- Give byte ranges and decode work idempotency keys so work can be reused.
- Formats may supply both keys and scopes so the engine can drop cached values by scope.
- Design the API and architecture so bugs are hard or impossible to write; keep futures out of the core; keep format APIs simple; focus on happy paths first.

These are requirements. A design may say what one costs; it may not drop one.

## What was built instead, and what it showed

- One owner behind one lock with a fixed order of choice (output, room, reads, work, exploring) and constants (`ahead` batches, packet size). Correct: 58 scenarios, every order of small scans, 20,000 random scans. Slow: at 32 workers it keeps 41 to 43% (large batches), 49 to 51% (small), 31 to 35% (dictionary) of the same work without a scheduler, and 17 to 34% when a device thread lands the reads. The lock is held 55 to 79% of the time. At one worker it keeps 93 to 97%.
- Before it, locks per slot and registry with counted wakes: some thirty defects of one family (lost wakes, counts that disagree with states).
- An experiment with sticky roles inside that registry lost (`rounds/roles.md`). It had no queues with lengths and drain rates; roles were a preference in the choice under one lock. It says little about this design.
- Keys written by hand by formats gave one identity to different values in three readers (`reviews/codex-keys.md`). They were global and spelled out by hand. Keys by formats are accepted (see `owner.md`); what has to change is that a mistake is hard to make and is caught.

## A direction to attack

1. **Correctness and policy are apart.** Correctness lies in one table from key to the state of that work. Policy lies in queues, whose lengths and rates may be read stale, since a wrong choice costs time and never rows.
2. **Every piece of work has a key that says what it is.** A read: object revision and byte range. A decode or parse: a key that the format gives. **The format also names a scope for it** (file, row group, column chunk, page run, whatever it has), and scopes nest. A key need be unique only within its scope, so it can be as small as an ordinal. When every row of a scope is finished or rejected, the engine drops all that the scope holds, without lists of holders; under memory pressure it may drop a scope's finished values early, since asking again makes them again. Asking for a key twice gives the same work; completing it twice is harmless; retrying is asking again. Reuse across batches, cuts, columns, retries and, with a shared table, scans, is the same mechanism.
3. **An item that lacks something parks at one key, in the same critical section that sees the key unfinished.** When it runs again it asks for all its keys again, which is free for those that are done. So there are no counts of missing inputs, no lists that can disagree, and a lost wake has nowhere to be written.
4. **Four stages joined by queues:** frontier (explore), reads to issue and in the air, ready work, output. An item is in one place and moves by ownership.
5. **Lengths are times.** A queue's length divided by the measured rate at which it drains is the time until it runs dry. It should last just longer than its supplier takes to refill it. A worker pushes the stage whose queue will run dry first relative to that; if all are long enough it does what is nearest the output. No constant numbers of batches or bytes.
6. **A worker keeps its stage** until the signals cross a band, with its own local queue, and takes from others only when its own is empty. In steady state most steps touch no shared line but the table's shard of the keys they need.

## What the answer must contain

- The types (at most 80 lines), the worker's loop (at most 40 lines of pseudocode), and the rule of choice as a formula with what is measured, by whom, how stale it may be, and its behaviour at the start, at the end, with a stalled device, a resident file, a selective filter and a tightening top k.
- Keys and scopes as a format author writes them, shown for a Parquet chunk with dictionary and pages, a Vortex zoned layout, and a Lance page. How a wrong key (two different works, one key) or a scope that ends too early is prevented by the API or caught by the test harness (`rounds/audit.md` on ngates/sn-audit), since it would otherwise give wrong rows in silence. How a scope relates to `Region`, which already knows which rows are open.
- What is keyed and at what grain. 1K-row pages by the million: what is the unit, what does a lookup cost, which work is cheaper to redo than to look up? Partly overlapping ranges. When does an entry go away?
- Contention: shared lines written for each batch in steady state, with numbers, for the shapes of `rounds/onelock.md` at 32 and 64 workers.
- Ordered output, limits, memory, failure and the end, each in at most five lines, with the simplest rule that serves common scans.
- Why the defect families of `reviews/defects.md` A, C, D, K, L cannot be written, or which can.
- What of `crates/scandal-next-core` (sn-core) stays: tests, scenario world, bank, tables.
- What a format author and a host see.
- The cheapest experiment that could refute it, and the order of building.
At most 200 lines. Fewer concepts than today: list them.

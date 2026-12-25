# corefix: findings of the concurrency and pruning reviews

One commit each. Every fixed finding has a test that failed before its fix.

| finding | outcome | test |
|---|---|---|
| concurrency 1, lost raise | fixed | `loom_the_most_urgent_use_wins` |
| 2, kept bytes stay in `pending` | fixed | `bytes_that_nobody_parses_are_not_pending` |
| 3, panic in `take_reads` and `complete` | fixed | `a_panic_on_an_io_thread_ends_the_scan` |
| 4, tasks counted again for every wake | fixed | `a_task_wakes_one_worker` |
| 5, `likely` bytes stay speculative | fixed | `likely_bytes_that_are_needed_become_as_urgent_as_their_cell` |
| 6, `listed` | skipped, replaced by the change to cell storage | |
| 7, callback under the `wake` mutex | fixed | `wakes_do_not_wait_for_each_other` |
| 8, stuck check after the last read | not reachable, code left alone | |
| pruning 2, dynamic conditions may only tighten | stated and enforced | `dynamic_conditions_decide_nothing_that_a_later_value_may_take_back` |
| pruning 3, a proof that fails to evaluate | decides nothing | `evidence_that_fails_to_evaluate_decides_nothing` |

## Notes

- **1.** `register` asks each slot for its urgency under the registry lock, so the lock order is registry, slot, cells. This is one uncontended slot lock for each registered span. If the raise came first the slot already says so, and if it comes later it finds the run.
- **2.** Bytes that arrived and that nobody wants count in `reserved` only. A cell that a batch waits for also leaves `pending` from the arrival until that batch looks at it again.
- **3.** If a wake callback panics and panics again while the scan closes, the process aborts, as for any panic during unwinding.
- **4.** This needs one new count, `woken`: wakes that no step has answered. `idle` cannot carry it, because it already leaves out workers on their way, and `ready` does not say which tasks somebody was woken for. It may be too low, which wakes one worker too many, and never too high: each step takes one off, and a step that finds nothing resets it. So a host that merges two wakes cannot strand a task.
- **8.** A parked task waits only for events that somebody still owns: bytes in a run or a flight, or a slot that a claimed task runs. A parked task holds the slots it subscribed to, so none of its runs is withdrawn. A completion that takes the last waiter unparks under the scan lock and wakes. A withdrawal by a tighter condition drops the task too, and that wakes every idle worker. The reviewer found no way in either. This is an argument from reading, not a proof.
- **Dynamic conditions.** Rows rejected by exact evaluation are gone as well, so a condition that may loosen is not evaluated on rows either, unless it guards one that can fail. A comparison whose operator the host has already negated looks like any other, so that part stays the host's contract. `vortex-functions` moved from the development dependencies to the dependencies, to tell a comparison that has no value yet.

## Runs

- `cargo test -p scandal-next --lib`: 43 pass. `a_chunk_that_describes_itself` fails, as before.
- Loom, six models: 778, 40, 26, 12, 7 and 4 interleavings, all pass. Without the fix the new one fails.
- Oracle, simulated: 10,000 of 10,000 cases pass.
- Oracle, threaded: 20,000 cases still running when this was written.
- Not run: the readers' tests and real files, and no cost was measured for the slot lock in `register`.

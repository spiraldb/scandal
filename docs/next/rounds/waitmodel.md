# Stop before the port — D48 step 3

The pre-issue drain in lifetimes.md §2 line 117 alone violates invariant 7.
Shortest witness from a published candidate and a required flight q whose waiter already fired:

1. I takes the scan lock and drains an empty failed list.
2. B fails q and lists its inbox under the run and list locks. No second wake.
3. I takes the registry lock and dispatches the candidate.

Holding the scan lock throughout does not exclude B. The same gap violates invariant 10
if q wakes a task with another queued run. `loom_publication_before_dispatch` observed
the candidate unissued after publication and then returned by I in both mutations.

Smallest correction tested in `src/wait.rs` only. At transfer to flight, under the last
lock in the order scan → registry → slot → run → lists, refuse transfer if either list
has news. Leave the run queued, release locks, drain and retry. Publish a parked wake
at list insertion. This needs no new waiter state. Issue here means dequeue, since
delivery can always race the return to the caller. No production port or design edit.

## Model coverage

12 tests in `src/tests/wait.rs`, 321 Loom executions (schedules, not distinct heap states).
Preemption bound 1 for four threads, 2 for end, 3 otherwise. Counts by test suffix:

| Scenario | Executions |
|---|---:|
| four_threads, optional opener vs T, q succeeds / fails | 48 / 52 |
| publication_before_dispatch, wake / required error vs I | 12 / 9 |
| rebind_between_flights (three flights), epoch_during_wait | 8 / 16 |
| early_wake_vetoes_publication, late_wake_at_reused_position | 23 / 8 |
| drop_while_issuing_and_firing, two_urgencies | 18 / 13 |
| optional_open_failure, more_input_failure | 20 / 22 |
| end_closes_registration_and_issue, crossing_leaf | 60 / 12 |

The four-thread case starts parked with r and q issued. The nonempty dispatch race and
More are split out. Clarify §2 line 126. If c is K's extra byte input, its failure
fails K for required asks then present. Only a later, uninformed T retries c, retaining r.
One input at a time, one queue candidate per take, no limit deferral, charges or coalescing.

## Mutations

One edit at a time in test copies under target. 26 rejected, three survived.
The first early-publication and unlocked-park mutants survived until the early-wake
model checked both dispatch and a concurrent drain. Both now fail.

| Mutation | Witness or reason it survives |
|---|---|
| Check then subscribe outside run lock | Rebind parks with all runs settled |
| Check then subscribe outside slot lock | Crossing loser stays parked |
| Check close outside registry lock | Registration survives end |
| Arm outside scan lock | Early drain loses wake |
| Give run the slot lock rank | Crossing trips lock-order assertion |
| Split park CAS into load and store | Early wake overwritten |
| Push again on Woken | Double push between flights |
| Skip private / slot arrival fire (two edits) | Rebind / crossing stays parked |
| Skip opening finish / request drop fire (two) | Crossing / dropped asker stays parked |
| Skip stale epoch wake / ignore epoch (two) | Old wait rearmed / stale run issued |
| Skip repark with pending runs | First flight restarts task |
| Skip waiter address comparison | Late arrival readies replacement |
| Keep dropped ask / choose lowest urgency (two) | No withdrawal / crossing issues optional |
| Publish before park succeeds / keep publication on unpark (two) | Early wake permits issue |
| Skip failed drain | Required open failure unheard |
| Skip failed / woken check at transfer (two) | Publication race above |
| Skip retry / fail optional inbox (two) | Later T cannot open / optional asker told |
| Skip registry close | Late registration accepted |
| Replace failed list with inbox scan only at drain | Publication race above |
| Also scan all inboxes at transfer under lists lock | Passes, separate list saves linear scans |
| Fresh or Woken only, enqueue on first wake even before park | Passes, Parked saves early pushes |
| Skip fire on clearing failure | Passes, failure emptied watchers and failed looks leave none |

Ohm, four jobs, target-scoped `--cfg loom`, CI profile, locked scandal-next library
with feature loom. The 24-test `loom_` run passed the log check for both suites.
No ordinary scan or workspace tests run. Initial harness errors lost a run pin and
assumed issue always succeeds during a pending wake. Both corrected and rerun.

# Core build on ngates/sn-core

Before the change, src had 2,433 lines including 334 in bank.rs and ids.rs.
1. Block, token, region and one ring built. Cumulative and value_orders green.
   SCENARIO_CASES=20000 runs every built variant at every seed, checking Trial::check.
   The stock judge is unchanged. Its generated_contracts includes later gates.
   Cell allocation identifies its immutable recipe. Selection allocation distinguishes
   masks. Blocks use vectors for runtime arity, with direct local positions.
   Opaque values use Arc<dyn Any + Send + Sync>. Device takes owned reads.
2. Reads, landing and bank built. Cumulative and value_orders green at 20,000 seeds.
   One extent tree per pinned object, clipping in the core. One extent borrows
   its slice, crossing extents makes a contiguous copy for the recipe.
   Leave(true), seed 0 predicted credit after a running consumer returned.
   A token queued after the limit kept 8 bytes with no worker left to run it.
   Release queued tokens when no rows remain, including late handoffs.
3. Output, failures, limits, epoch and scenario world built. Verification
   SCENARIO_CASES=20000 CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo +ohm test
   -p scandal-next-core --no-fail-fast. 20,000 generated pairs and
   cumulative gate passed. Unmodified generated_contracts red on 1,290
   Divide seeds only (first 26). Dictionary landing works as a dependency,
   Shape::Dict and D62 are pending. Temporary fixed order and epoch.
   Ordered failures wait behind a limit. Otherwise failure closes at once.
   Work already running retains its inputs. No implicit overdraft. The host
   can allow the head to borrow for one turn. A refused result waits in Turn.
   Replaced scripts and owner transitions with plans, device arrivals and turns.
   The random generator, serial oracle and shrinking remain. Scheduling differs.
   Remaining old checks without counterparts include replacing recipes under
   a key, re-filing mutable waits, gap joining and retrying a joined failure,
   urgency between offers, ahead limits, and time-based packet assertions.
   No report, owner job identity or cyclic input graph can be constructed.
   81 checks slices of a declared 64-byte extent, not deciding to bridge a gap.
   152 declares the three deciding inputs. Lattice choice is step 6.
   The cumulative gate and the scenario suites pass together, 56 tests including
   api, makers, orders and rules, with --skip contracts::generated_contracts.
   The full judge ran separately as well. No change to mod.rs or reference.rs.
   The bridge counts transitions from landing to runnable CPU in Join.
   No timer or worker policy. The fixed roles are landing, CPU, issue, retry.
   Held cells are dormant until demanded. Split installs both children under
   the output lock. Child handles retain the parent. Bound input here is a
   selection of root positions, intersected at tightening and settlement.
   The format-level plan and predicate generations belong with the lattice.
   A charged Value keeps its backing live even after leaving the scan.
   Decoded weights become known on return. A refused result is in memory
   before the bank can admit it. No advance reservation of unknown weights.
   Idle read extents give way to reads and values. Decodes leave by scope.
   A short or dropped read and an empty More use u32::MAX as the error.
   Temporary EventCount shares a version at the bank so peers see credit.
   Target-scoped --cfg loom with --features loom --lib loom_ explored 13
   schedules for the ring and sleep key. D61 and event.rs still belong to stages.
   Real four-worker test checks 16 ordered outputs and three physical reads.

Regressions kept
- arrival_after_done_needs_no_more_turns_for_credit found 8 bytes left after
  Done. No next turn was due. Both close and a late landing drain the queue.
- a_failed_retry_cannot_park_behind_a_second_input found a missing cross-block
  wake. Binding an already failed input publishes failure just as landing does.
- a_failed_root_does_not_wait_for_unrelated_credit found a failed result behind
  a bank refusal. Failures propagate before the draw for successful siblings.
- a_decoded_value_can_replace_an_idle_read_without_debt stalled at 8 bytes.
  Only reads tried eviction. Now value admission can also evict idle extents.

Size and cleanup
- 2,433 to 1,304 compiled non-test lines. 1,652 non-test lines on disk.
  The old owner, table, filing, issue, settlement, answers and audit are gone.
  Automatic approval review blocked broader deletion. Uncompiled state.rs,
  work.rs and tests/world/{orders,pair,script}.rs remain. The owner benchmark
  is preserved as examples/lock/owner.rs so Cargo no longer builds it.
- No commits, formatting, clippy, workspace builds, wall times or floor runs.

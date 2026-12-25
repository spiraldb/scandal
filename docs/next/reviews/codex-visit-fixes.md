**Do not merge yet.** The five original examples appear fixed, but findings 2, 3 and 5 have remaining gaps. The new guard also leaves stale notifications at close.

I reviewed `1178ca04` with `git show`. Code and test descriptions below are verified by reading. Interleavings and consequences are inferred. No edits, builds, tests or subagents. Paths are relative to `crates/scandal-next/src` unless indicated.

## Remaining findings

**High — Wake callbacks can strand workers during unwinding.**  
`scan.rs:396–402,877–905`. A completion readies two batches. The scan subtracts two idle workers before calling either callback. The first callback panics. Unwinding closes the scan, but neither worker remains counted. The second never receives its wake. This predates the patch. Attempt every notification before resuming the first panic. `tests/faults.rs:43–68` exercises only one initial wake.

**High — An optional failure can still poison required work.**  
`resolve.rs:193–201,503–513,524–535,602–607`. With lending enabled, an idle leaf captures a shared cell. Evidence then fails that cell. The leaf’s first required visit sets `insisted` and retains the failed input. Only promotion replaces failures. Apply the same replacement on first required use of preassembled inputs.

**Medium — Failed evidence still waits for unnecessary reads.**  
`reads.rs:26–46`, `resolve.rs:270–279,540–560`, `evidence.rs:228–238`. Repeat finding 2 with B held by the plan. A fails, but B survives, so its queued read still blocks exploration. Wake on the first event, reconsider dependencies and withdraw unused requests. Apply finished evidence immediately.

**Medium — A blocked child can still be built twice.**  
`explore.rs:478–482,582–585,606–627,738–756`. Descent reaches an unopened child after finding a batch boundary. The batch fills the exploration goal. A split through that child searches only the open path and `early`, rebuilding the child already awaiting refinement. Decline cuts through an existing blocked visit.

**Low — Close retains stale waiters.**  
`scan.rs:368–371,397–402,531–535`, `reads.rs:43–47,350–362`. Cancellation bypasses `guarded`; panic skips its drain. Dropping parked tasks can populate `woken` until scan destruction. Disable and empty the list under its mutex at close.

## Regression coverage

- **1 fixed.** Depth participates in identity. Both projection and pruning exercise the original error (`evidence.rs:93`, `explore.rs:668–674`, `tests/nested.rs:189–206`).
- **2–3 original cases covered.** `tests/faults.rs:73–99`, `tests/models.rs:163–183`, `tests/slots.rs:245–289`.
- **4 fixed.** The forged marker test checks the precise rejection (`scandal-duckdb-format/src/codec/string/mod.rs:638–644`, `scandal-next-duckdb/tests/differential.rs:432–454`).
- **5 original case covered** by construction counts (`tests/cost.rs:228–240`).

I found no double wake, park race or recursive registry lock. Public `Batch` owns no slots. Dropping a copyable `Read` still strands its flight (`scan.rs:80–109`, `reads.rs:237–252`). Implement D29.

Make `Scan`’s field private in a child module exposing only guarded closure access to `Shared`. That makes bypassing the guard a compile-time error.
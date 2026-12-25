**Do not build this revision as written.** Keep the slot, uncounted wakes and travelling charges. Build the regression cases first on the integrated `ngates/sn-base3`.

I verified the code and documents by reading. The failure sequences below are inferred. L means `docs/next/lifetimes.md`, B means the `base3` worktree. Rust paths start in `crates/scandal-next/src`.

### The thirteen objections

Against `codex-lifetimes.md:7–35`, **1–3 and 10 are answered** in principle. The lock order, fresh uncounted waits and successful-value peek address their causes. **4–9 and 11–12 are partial.** The remaining problems follow. **13** loses the `Away` clone but still needs allocation measurements (L:65,80,95,101–115,162).

### New problems

- **Critical — Empty waits.** Resident registration ignores readiness and parks every batch. The old zero count made it ready. A fresh waiter can now park with nobody to wake it. Return `Ready` unless an independently completable event remains (`batch.rs:90–96`, `scan.rs:840–858`, `reads.rs:37–39`, L:41).

- **High — Retry.** A speculative `More` input fails. Clearing `slot.failed` leaves its run’s immutable `Err`. Private runs lack `Request::look` altogether. Rebind every failed position, preserving successful and flying siblings. Consume failed optional offers once. L:126 also promises success incorrectly if T rederived and required c before c failed. That error must stick (L:13,49,74–76,121–126).

- **High — Demand.** One task requires K for filtering and speculates on K for projection. The two request handles are indistinguishable. Dropping one can remove the wrong ask. Combine paths per inbox and slot at strongest urgency. Reindex promotions immediately, since inspecting the queue front cannot discover a promoted tail (L:45–53,71–76,87–91).

- **Critical — Publication.** Zero is also the epoch without advice. Claimed, ready and starved tasks can pass the test. `Waiter` cannot reach `published` on wake. Gate seeds and neighbours on the inbox’s current parked waiter and epoch. Notify upon publication. Today a reader can wake before park, find nothing eligible and sleep again (L:31–45,90, `scan.rs:533,846–858,996–1009`).

- **Critical — Dispatch.** Retrying an ineligible `queue.first()` spins under the registry lock. Breaking hides eligible work. Skip each blocked entry once. Tighten before every step without excluding rows and every issue wakes yesterday’s task. Recheck once and issue survivors against that snapshot within the same step when capacity exists (`reads.rs:290`, `scan.rs:641–664`, L:90).

- **Critical — Failures.** A child asks before insertion. A shared flight fails. Draining finds no entry, or the parent receives the child’s error under LIMIT. Give each child its inbox before asking, preserve it across moves and check on insertion. Queue position plus inbox once. Check a pending flag at dispatch commitment through closure or deferral. Otherwise failure between `step`’s check and `take` escapes. This also avoids locking an empty list and searching all entries per failure (L:117, B `scan.rs:638–643,888–920`).

- **Medium — `Wait::Runs`.** No inversion if delivery releases runs before scan and `unpark` releases the wake list first. Separate arrivals take k(k−1)/2 run locks under scan. Watch the first missing private run with a moving cursor. Failures still use inboxes (`reads.rs:113–125`, `scan.rs:613–624`, L:115,183).

- **High — Backing.** A tiny slice legitimately pins 8 MiB, throttling others. Lance can clone bytes past `Held`, losing the charge. Attach credit to the buffer owner and detach small retained slices under pressure (L:54–55,97, B `scandal-next-lance/src/full_zip.rs:40–43`).

- **Critical — Admission.** The exempt head can progress alone. But a later opener refused credit for `More` can sleep owning K while the head waits for K. Save `More`, relinquish opening and wake dependants before `Starved`. Extend head credit through required dependencies and retries (L:24–28,97,107).

### Build order

**High — §7 is coupled.** Step 2 needs 7 and 10 for R5/R6. Step 4 needs failure handling from 6. Step 5 needs 6 and publication from 9, and R8 needs 7.

Start with **1 and 3**, adapting the audit’s event inspection (`runstests/tests/sim/reads_audit.rs:16–20`). Keep base3’s 8, typed inputs and incremental evidence (`B scan.rs:1043–1052`, `plan.rs:224–228`, `tests/incremental.rs:35–44`). Port runs once. Then implement demand, publication and failure together, followed by reconciliation and admission. Measure the private-wait shortcut last.
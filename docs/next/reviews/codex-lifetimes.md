**Do not build this version.** Keep runs, private leaves, explicit demand and travelling charges. The proposed waiter and failure protocols still allow permanent stalls. Several “impossible” findings remain possible.

I verified the code and documents by reading. The following interleavings are inferred, without execution. **L** means `docs/next/lifetimes.md`. Source paths are relative to `crates/scandal-next/src`, with other worktrees identified explicitly.

## Blocking findings

1. **Critical — Lock inversion (L:38–44,69,179).** `take` holds registry and run, waiting for the slot. The last `Want::drop` holds that slot and needs the run lock to mark it withdrawn. `settle(More)` updating existing runs has the same problem. `want` holding the cell table while acquiring a slot also conflicts with `keep` under a slot (`resolve.rs:263–276,522–530`). Let the registry alone withdraw queued runs, checking demand under the slot lock, as in `evifix/resolve.rs:266–287`. Release the table before locking slots. Defer registration, pin destruction, retention and scan-level failure processing until unlocked.

2. **Critical — Counting wants deadlocks an ordinary dependency chain (L:67–70).** One task wants P, which needs C, which needs bytes. Both values are unsettled. `need=2`. C's bytes arrive and fire C. Nobody can open C or P until the task runs. With no other work the existing engine reports an internal error (`scan.rs:696–700`). Count independently completable events only, including private runs and other workers' opening claims. Keep failure subscriptions separately.

3. **High — Derivation and parking count different things (L:25–29,59–70,150).** Count A and B. A settles before `look`, which returns `Done` without arming. B fires once. Conversely, counting remaining wants after A fired counts its change twice toward readiness. Advice can also reset a partially completed wait and repark without a sweep. Compute the count from successful arm operations in that exact turn. Never reset and reuse the old count.

4. **Critical — `More` still loses required consumers (L:68,94).** B requires K and stalled Z. An evidence worker opening K returns `More(C)`. K fires once. B remains parked behind Z. The worker requests C optionally. C fails, and K inherits the failure and tells nobody. B never subscribed to C. Make `More` and inherited failure invalidate every affected derivation immediately, regardless of the success count. Preserve the distinction between invalidation and reporting an error.

5. **Critical — A lifetime waiter cannot identify a wait (L:22–32,124,132).** A publisher copies an armed ask, unlocks and pauses. The task wakes elsewhere, removes that ask and calls `begin` at the same advice epoch. The delayed `changed` now satisfies a different wait. A delayed `fail` can arrive after `finish`. Moreover, an explorer advances its position and publishes batches, a waiting child and siblings (`explore.rs:141–146,287–306`, `scan.rs:857–867`). Immutable `at` can route a wake to the wrong entry. Keep a fresh waiter per parked derivation and distinct waiters per child. Record failure under the publication lock before removal can win. Retain pointer-identity checking (`scan.rs:1066–1075`).

6. **High — Failure can still lose to dispatch (L:82,95).** Evidence wakes an explorer. Its required footer fails while it is ready rather than parked. A wake restricted to parked tasks does nothing. The next synchronous step issues another read before `start` can inspect the error (`hostapi/scan.rs:655–668,1111–1124`). Publish required failures independently of readiness and consume them before dispatch, including for claimed and memory-starved tasks. Preserve LIMIT deferral.

## Demand, retry and withdrawal

7. **High — Failed attempts have no reliable successor (L:43–55,68,83–86).** A crossing leaf fails speculatively. A later cut inherits the same immutable failed slot (`explore.rs:599–605`). `want` accepts only cells. Separately, failing one input removes a cell while another input is flying, permitting its duplicate issue. An old pin can subsequently retain the obsolete attempt. Give shared identities a replaceable attempt, preserve outstanding inputs across replacement, and condition removal and retention on identity. Consume failed optional offers once per visit, or repeated derivation retries forever (`evifix/evidence.rs:241–269`).

8. **High — Urgency has three owners (L:32–51,130).** An evidence ask queues a run, a required ask joins, then leaves. The cached urgency and registry index can remain required. Charging each ask also counts shared runway repeatedly. A private issued run retains its compulsory `Column(Ask)` even after pruning. Derive effective urgency from current asks, reindex both directions, charge runway once per run, and allow an issued run to have no asker.

9. **High — `begin` reopens the dispatch race (L:25–29,63,85).** A wakes the explorer and eliminates B. Another issuer sees the reset waiter before B is removed. Similarly, issue can win between editing a column and reconciliation. Keep demand ineligible through derivation, publish eligibility only after reconciliation, and atomically withdraw-or-observe-issued before rebinding survivors. Preserve issued slices if issue wins.

10. **High — Advice remains capable of binding (L:48,59–62,80).** `Away(Need)` is unbound. `look(None)` can potentially return `Open`, whose `settle(More)` has no stated restriction. Give advice only a successful-value peek.

## Memory and cost

11. **High — Charges miss retained storage.** A cursor lends a large page then blocks on another column before any `ColumnLeaves::edit` (`explore.rs:509–514,696–713`). A tiny surviving run slice also retains an entire coalesced buffer, including gaps (`reads.rs:344–356`). Defer lending or charge cursor storage. Charge shared physical backing through its last retained slice.

12. **High — Accounting is not admission (L:16–19,169).** Two workers can spend the same free bytes on `More`. Denying both when already over budget can strand the head. Transfer grants into reservations atomically, return unused credit, and extend the head exception through every dependency and retry.

13. **Medium — Private costs are unproven.** Copying `Need::Value` into `Away` adds an Arc operation per occurrence. Two inputs overflow inline capacity. Move descriptions or index them. Even unchanged measured allocations exceed the rounded gates (`rounds/runs.md:93–99`).

**Build a smaller revision.** Start with the `evifix` withdrawal and evidence regressions. Move admission and atomic registry closure alongside charges. Drop the lifetime waiter, cached urgency and automatic `Pin::drop` retention. Prove the replacement wait protocol before porting either branch.
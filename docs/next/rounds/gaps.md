# Cursor gaps

List projections and both outer UNNEST answers come from walking source scalars. Only the projection carries source addresses. Tablet list test passed.

## What to keep when Present goes

Paths below are relative to scandal-next/src at the branch base.

* **Needed.** explore.rs:133,430,731 and evidence.rs:236 visit a demanded branch before building its successors. A wide file can still pay for every group and every page end up front (lattice/cursor/pages.rs:280,342). Keep the ability to skip constructing a cold suffix under a limit. scan.rs:374,415 and batch.rs:52 also cap work using certain rows. Keep exact prefix accounting, not the doubling batch policy.
* **Needed.** scan.rs:946 revisits parked requests on tightening. The cursor rechecks rows and revokes prefix demand but can still issue an obsolete advisory read. evidence.rs:73,291 and ledger.rs:106,162 credit shared purchases and weigh alternatives together. Keep this for overlapping maps and refinement. aggregate.rs:161,192 permits partial coverage per measure. device/plan.rs:122 generally needs complete coverage for all measures. Keep the residual saving for mixed aggregates.
* **Needed.** resolve.rs:889 detects dependency cycles. A recursive cursor recipe can revisit its own slot. resolve.rs:779 and reads.rs:26 distinguish evidence from required failures. A failed parse can lose only a proof, but the cursor must also isolate optional transport failures (device/io.rs:46). region/values.rs:115,234 compacts survivors before waiting. Keep bounded retention under sparse filtering. **Unneeded** opportunistic retention beyond a declared scope (resolve.rs:1007,1027). Prefer explicit holds and adjacent edge sharing. Host loans (scan.rs:185) still need a consumer in the cursor. Preserve the saved transfer if a host lends bytes. Speculative likely dependencies (resolve.rs:779) can hide one round trip and should compete on cost. Keep the suffix reuse at :934, already in device/scope.rs:130.
* **Needed for hosts and tuning.** scan.rs:441, reads.rs:345,435 and scan/host.rs:262 report peak, pending and queued bytes, waste, overlap, withdrawn needs, reopens and measured link. device/records.rs:59 leaves those zero and counts pages/files in place of leaves/nodes only with counters. Its reads count issues, whereas Present counts successes. Expose comparable physical work and pressure. **Unneeded** explorer count, lock timings (counters.rs:115), ready count and fixed lookahead target (policy.rs:123) tied to the old queues.
* **Needed in reader tests only.** audit/mod.rs:57,123,168 and audit/evidence.rs:36 check disjoint inputs, refinements and statistics against decoded values. This interpreter imports plan alone. Keep those checks separate from expected query answers.

## Removal order

1. Move the eager audit to reader test support. Preserve the public plan, condition, fields, query, seam loader, recipes and link. Move scan.rs:167 resident_zones and resolve.rs:679 to plan, evidence.rs::zone_cells to plan, keep the cut constants used by plan.rs:400 and dictionary pricing from policy. Remove Request pinning in condition/domain.rs:249,255,283. Keep Rates and Kind from ledger and the zone/plan helpers through aggregate.rs:142 plus empty_group.
2. Retarget host defaults, comparison tools and examples, remove Present-only arms, fixtures and trace assertions after porting the contracts above. Preserve cursor tests' shared fixtures. Remove the Present variants of Side, Hand and Of, Present construction, ledger probes and legacy issue path in scan/host.rs. Keep Bind, reader queue, callbacks and cursor cancellation.
3. In one build change replace scan.rs by host/readers exports. Remove handle, explore, batch, region, reads, resolve, old evidence visits, remaining policy, ledger offers, region aggregates and old lock instrumentation/sync. Drop the control simulator driver, old unit modules and unreferenced features. Check consumers and rerun the same suites.

## Checks

In lattice::cursor::tests::generated_cases, turning the first null list flag true failed row equality at seed 51. Advancing each noninitial child base by one failed at seed 2 (invalid selected lists). Passing over the delete plan failed row equality at seed 11. One change per run, each restored before the next.

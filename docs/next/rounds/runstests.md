# Run registration regressions and simulator checks

All eight failed before any engine fixes. Each is ignored separately in
`crates/scandal-next/src/tests/findings.rs`. Replayed together with
`cargo +ohm test -p scandal-next --lib findings -- --ignored --nocapture`.

1. The explorer ran the failing parser once. The worker went idle while the
   other required input was outstanding instead of returning "dictionary failed".
2. After training on 1000 rows, the second batch lost "lost A" and returned
   successful empty output when the other conjunct rejected every row.
3. Page zones proved the filter. Failing the advice-only cell read failed
   projection of the other column with "bad read".
4. A failed optional child added by More escaped as "optional child" on
   promotion. Only the first attempt was failed.
5. Four parked batches retained 32768 lent bytes plus 32768 filter bytes
   in flight. Peak was 32768. Buffer uniqueness checked the lender's aliases.
6. After the first filter removed the second page, the head requested 456
   bytes. With that read still out the later batch passed its second filter
   and issued 64 bytes, exceeding the 512 byte budget even counting only these two.
7. The second batch reissued object 1 bytes 0..8 before the dictionary returned.
8. After both headers arrived, the surviving request was 16 bytes instead of 8.

## Simulator

`SIM_TRACE=1 SIM_SEED=0 SIM_CASES=64 cargo +ohm test -p scandal-next --features sim-audit --test sim oracle::audit -- --nocapture`

The feature enables test probes for reservations, live subscriptions, row sets,
cell lifetimes and retained arrays. A normal build omits these probes. The fixed
regressions use scan behavior only. No engine fixes.

Every event checks live queue commitments plus full flights, delivered and lent
backings still shared with the engine, declared weights of live cells and opened
pages, decoded arrays and held output. Buffer uniqueness and weak references
track lifetime independently. The comparison includes gaps in physical reads.
A queued commitment is counted separately from bytes already in memory.

A single injected completion has a unique error. Any required wait observed on
that flight, including promotion, obliges the scan to report it unless the host
already got its limit. Failed attempts remain retryable for overlap checks.
All physical overlaps count in flight, and after successful arrival at 1 GiB.
Wait checks use candidate rows in the file or group, and for batches the page
inputs still needed by projections or unproven predicates. They see evidence
already applied by the scan. A declined trailer must disappear from the wait.

## Seeds

59 of 64 failed. Only 5, 40, 43, 47 and 53 passed. Lists overlap.
The toy varies cell-only leaves, plain and dictionary pages sharing a hint,
and adjacent trailer entries alternately requested through More or declined.

- Finding 2 — 2,7,11,12,37,38 lost a required failure and ended successfully.
- Finding 3 — 42,58 waited on the advice-only cell after page proof.
  Seed 15 also waited on input outside remaining demand. Cause unconfirmed.
- Finding 5 — 29 held 8456 lent projection bytes outside the reservation.
  Gaps equal to all loans also occurred on 15,17,20,26,30,32,35,36,45,57,60.
- Finding 7 — 3,14,28,49 reissued the same outstanding dictionary extent.
- Finding 8 — 13,17,19,48,54,59 waited on declined trailers. Seed 54 kept
  the second eight bytes of a 16-byte extent after the codec declined them.
- No independent seed identified for 1, 4 or 6.

Two runs produced identical per-seed traces. The following checks group additional
observations by measured difference. A matching size alone cannot establish cause.

- Physical overlaps with flights on 18,46,59 and arrived bytes on 18,59
  involved coalesced extents. These may include gap bytes.
- Short by queued cell bytes on 0,1,3,4,8,9,14,15,16,17,18,19,23,24,25,27,
  28,32,34,42,46,48,49,50,56,58,59. Seed 0 omitted 128 bytes before issue.
- Short by retained decoded arrays on 1,2,7,8,9,10,11,12,15,18,19,27,31,
  32,33,37,38,44,46,48,52,55,59,63. Seed 2 omitted 90 bytes at step 17.
- Excess after injection on 2,7,10,11,12,21,31,37,38,39,44,63.
- Other deficits on 1,2,4,6,7,8,9,11,13,15,17,18,19,22,26,27,29,30,32,33,
  38,41,46,48,50,51,52,55,56,57,59,60,61,62. Multiple effects can coincide.

The ten existing runs tests and ordinary simulator oracle seeds 0–15 passed.
Used Ohm with four build jobs. No full suite, threaded sweep or benchmarks.

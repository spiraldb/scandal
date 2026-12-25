# Bridge

`contracts/host.rs` drives one `Core`. Implement it for a threaded scan and
call `generated::<YourCore>()` or `judge::<YourCore>(trial, seed)` in a test.
Start with the supplied Script and Config. A turn steps the given worker
once and submits owned reads through Device while it can lend source names.
Idle requires a full shuffled round without progress. The host lands reads
in seeded order, fixing only races the trial needs. SCENARIO_WORKERS sets
the count (default 1–8 by seed, Divide supplies its own). No threaded run.

Stepped is the only reference. It runs the recipes, cuts, resolves keys and
bytes, and orders batches. The wrapper queues reads for credit and flight
limits, allows debt at the head, charges queued output until handoff and
stops after a whole batch under the one-row limit. It counts productive
turns after landings as wakes and computes link prices. These are simulated.
Script chooses cuts, evidence and expression work. Leave holds a sibling
open across exit. Only present* runs a consumer during another turn.

The old judge expected reuse after releasing the only asking scope.
Overlap(After) and Abandon now keep it across both halves. Remake checks
a fresh read and decode after release, with a shared sibling or without.
Page(During) requires both halves to hear the inherited ask. Last checks
the value even for a batch closed with zero rows.

`SCENARIO_CASES=20000 CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo +ohm test -p scandal-next-core --test scenarios contracts:: -- --nocapture`
Wrapped Stepped passed seeds 0–19999, both generated_reference and all
48 variants per seed (18 rules and five trials, 960,000 catalogue cases).
SCENARIO_SEED=26 SCENARIO_WORKERS=32 also passed the catalogue.
Each fault runs the same generated population. First intended witnesses follow.

| Fault | Seed | Fault | Seed |
|---|---:|---|---:|
| LostWake | 28 | WrongKey | 0 |
| DoubleClose | 21 | Leak | 31 |
| FatalAdvice | 13 | IgnoreAsker | 16 |
| StaleDeletes | 7 | LostHandle | 11 |
| LateError | 14 | EarlyJoin | 32 |
| PrivatePage | 43 | PrivateCell | 44 |
| Identity | 45 | Idle | 46 |
| Debt | 47 | | |

Legacy generated_contracts failed 1,290/20,000, first seed 26. All are
missing Divide in present*, a bridge gap. Its cumulative and order tests pass.
loc.py counts 1,630 lines, 1,228 without present*. No seam edits.

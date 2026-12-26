# Judge of keyed cores

The old seed selected a script with its own assertions. Most ran with unlimited
credit and 128 slots. More seeds repeated the same few lifetimes and landing orders.

In tests/scenarios/contracts, generate.rs draws a tree, layouts and a frontier.
The description gives spans, keys, dependencies and More. The frontier chooses
early asks, gates, cuts, rank and how to close. The device independently delays,
fails or truncates packets. Submit, frontier and recipes can unwind.
ledger.rs interprets the graph on file bytes and device outcomes. Ordered batches
form a prefix through failure. Ranked results consume a multiset. A host stops
at a failed slot. Ask::Fail itself must stop publication at the failed region.
A key may be rebuilt after its last scope leaves. An overlapping declaration
can be rejected. A failed byte stays failed while held, as in Stepped.

host.rs keeps Idle registrations and drives selected workers, including after
a landing or output transfer. Parallel turns race each other, landing and cancel.
Weak references count backing allocations and weighted values once. Check the
bank between turns when no landing is queued, at rest and before dropping Scan.
After the first permanently stalled submission the judge allows another
8 × (workers + device slots) region starts. This is a test ceiling, not policy.
Specialists retain wide fan-in, prices, projection, positions, dictionary work,
rebuilding after release and cross-scan bank order.

## Evidence on 3e0511cb, Ohm, 20,000 seeds each on Scan and Stepped

| Review | Scan seed | Observation |
|---|---:|---|
| 1 | 14147, 115 | Recipe unwind strands the head with no flights, or leaves a byte drawn after Lost |
| 2 | 5645 | Child asks a user of a made input and receives unasked input |
| 3 | 6127 | With zero credit revision 1 bytes 4..6 fly for the tail alone |
| 4 | 47 | 77 more regions start behind one stalled slot, ceiling 24 |
| 5 | 10873 | 6..8 then 6..7 under overlapping demand |
| 6 | 17114 | Two sibling makers for the same key on one flight |
| 7 | 517 parallel | Cancel returns, two units remain drawn after drain in 5 of 10 replays |
| 8 | 2065 | Revision 1 bytes 2..4 arrive unclaimed and stay charged at idle |
| 9 | 15499 | A retry of failed 0..3 turns the expected error into success |

Stepped rejects 17114. At 3882 it settles by span. Ticket 3 fails after its
scope closes, ticket 5 succeeds for the same span, yet row 2 gets ticket 3's error.
It also admits 84 more regions at 47 and lets panics escape. It has no bank,
worker wakes or cancel. Check held counts and drop it on cancellation.

Run cargo +ohm test -p scandal-next-core --test scenarios with test opt-level 1.
Filter generated_scan, generated_reference or generated_parallel. SCENARIO_SEED,
SCENARIO_CASES and SCENARIO_WORKERS override replay. SCENARIO_SHOW=1 traces events.
Failures print reduced Rust tests for contracts/mod.rs. Races need repetition.
No late submission observed. No proof over all schedules, hidden copies, host
wake delivery, or the policy choices of a real plan walker.

# Joined3

9f51acf9 merges e22ce0a6 into 4af3840f. Both latency cases in pricing now take
each read. 0058db3f adds 83d70334. A racing judge keeps the ledger locked
from recording a landing through delivery of the taken read.

The physical read sets the charge. Each pin determines who gets the answer.
Keep 9409f4c3's sibling notification across Enter and Slots. Two siblings
can share even a padded submission. A failed landing follows the linked
pieces, removes each immediately and answers every existing pin. A retry
can bind before those pins drop. A separate flight in the gap keeps its own
answer. The joined evidence test checks counts and both wakes. 6daaa1e7
checks the intervening flight and retry before release.

The judge passed seeds 917030000–917032999 in parallel at 2, 8 and 32.
All 38 recorded cases passed Scan, Stepped and parallel at each width.
872316101, 872392007, 872317984 and 2002289 passed another 100 parallel
runs each at 32. generated_cases passed 6,250 variants of 2,000 seeds,
none skipped. Core and planner Loom passed 8 and 17 with CI log checks.

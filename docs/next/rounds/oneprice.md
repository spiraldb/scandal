# One price inside a file

The existing exposure and retirement operations publish the number of outstanding strips.
Prices read a relaxed snapshot. A single strip bears its own CPU cost.
No new lock or traversal is needed. The first publication can see only one strip.

Against 1ae25754f count lines up to the first test module in price, finish,
evidence, decide and plan. The control has 799 + 177 + 480 + 408 + 564 = 2,428.
Count functions containing an economic decision, excluding eligibility, measurement,
reservation, trial frequency and read-ahead. The old seven are Finish::rank,
File::pick, Price::{map, saving, finer}, Proof::bid and History::bid.
The two rules now are Test::first and Saving::net. The first scores groups of
tests sharing unpaid inputs. A page cut saves fixed work and a row cut saves
evaluation. The second compares the optional cost with expected work removed.
Projections and host handoff supply the work an advisory test could avoid.
Unvisited strips amortize a shared dictionary or proof over its uses.
The old companion wait, capacity, peer and payload accounting are separate.

Callgrind 3.22, release library test twenty_conditions, --ignored.
Take inclusive Ir on the 20,000-call edge to File::pick, excluding setup.
Trunk 972,201,036 Ir or 48,610 per decision.
New sizes 617 + 107 + 480 + 408 + 564 = 2,176, down 252. A joining
strip pays only extra wait. Entries riding with codes share startup too.
The scan counts live strips. Gather uses ready blocks plus the current one.
The old after_wave helper in io.rs now only has test callers and warns.

Test changes, by unique name prefix, all in the deleted pricing API except the last.
a_partial_cut, the_first_of_three, a_guard and a_pairwise_cycle keep their
head assertions and drop old tail totals. every_head_move enumerates grouped
cost per cut, replacing the fixed-tail oracle. a_miss_preserves, the_map_leaves,
the_exact_continuation and joining_a_paid_map compare avoided cost in place
of two finish totals. two_streams checks the shared startup numerically.
even_an_expensive_probe, a_free_miss and a_passive_map port the same decisions.
a_flight_can_hide sets one span. The ignored twenty_conditions assumes none
of its five 4 GiB maps can win. With one open strip, 30 ms and 1 GB/s, a map
costs 4.33 ms per use over 1,000 uses and beats half a wait. The original
fixture panics on a proof choice. Use 100 MiB/s on both sides for the loop.

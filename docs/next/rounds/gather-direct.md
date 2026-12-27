# Direct gather

One pinned visible file. Three scheduling concepts are ordered batches, blocks with waiting (batch, ordinal, lane) triples and a ready queue. The host lends addresses. The worker that completes a batch gathers duplicate lanes and retires scatter storage before delivery. To add deletes and residuals, check distinct group positions before payload and add a missing bit per excluded ordinal.

4f9323004 and 721546692 moved 1,753 lines into decode and reads including lists, net +107 Rust lines. Scan retains scheduling, urgency and cutoffs. The boundary improved, at the cost of a subscriber parameter and an Arc for traffic. No scan speed claim. 9486e7c9c applies the shared fixed-record change. Both sides cap priced gaps by spare credit after pending reads and decode.

Admit the head plus enough individual lanes to fill read seats. Extend the lead as the consumer drains. Reuse paid byte ranges on this root across admissions, evict under pressure and never reuse a masked decode for other lanes. Repeated setup and decode remain possible. Charge requests, maps, slots, selection and codec pieces, output and physical reads including gaps. Estimates are reservations, not allocator telemetry. Like scan, a head can borrow.

The adapter is bench/race/direct.rs. Use new binaries and fixtures under bench/race/repaired. Both 2,000-case mixed scan generators and the 2,000-seed gather oracle passed. The original scan at 7b10960e7 also exceeds the simulator's 300,000 active steps for seed 1992. An isolated diagnostic run with a larger ceiling verified all rows at 329,006 active steps.

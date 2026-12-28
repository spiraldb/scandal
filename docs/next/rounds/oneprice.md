# One price inside a file

Stop at the performance gate. DataFusion C23 wall and T17 CPU exceed 1.05,
as do DuckDB C41 wall and C6 bytes. No tuning or exception.
The existing exposure and retirement operations publish the number of outstanding strips.
Prices read a relaxed snapshot. A single strip bears its own CPU cost.
No new lock or traversal is needed. The first publication can see only one strip.

Against 1ae25754f count lines up to the first test module in price, finish,
evidence, decide and plan. The control has 799 + 177 + 480 + 408 + 564 = 2,428.
Count functions containing an economic decision, excluding eligibility, measurement,
reservation, trial frequency and read-ahead. The old six are Finish::rank,
File::pick, Price::{map, finer}, Proof::bid and History::bid. Counting the
Price::saving wrapper that delegated the comparison would give seven.
The two rules now are Test::first and Saving::net. The first scores groups of
tests sharing unpaid inputs. A page cut saves fixed work and a row cut saves
evaluation. The second compares the optional cost with expected work removed.
Projections and host handoff supply the work an advisory test could avoid.
Unvisited strips amortize a shared dictionary or proof over its uses.
The old companion wait, capacity, peer and payload accounting are separate.

Callgrind 3.22, release library test twenty_conditions, --ignored.
Take inclusive Ir on the 20,000-call edge to File::pick, excluding setup.
Matched 100 MiB/s loop 972,201,036 → 614,191,000 Ir, 48,610 → 30,710
per decision (−36.8%). Original 1 GB/s trunk gives the same count.
New sizes 617 + 107 + 480 + 408 + 564 = 2,176, down 252. A joining
strip pays only extra wait. Entries riding with codes share startup too.
The scan counts live strips. Gather uses ready blocks plus the current one.
The old after_wave helper in io.rs now only has test callers and warns.

Test changes by unique name prefix, including ports off the old pricing API.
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

Ohm -Zohm-defaults=no, release LTO off, 16 units. Control joined36 candidate,
second parent of 1ae25754f with identical source. Parquet, 8 workers, SF1,
C6/C41 on 100 files and C21/C23 on dq10. ab.py -w 8 -r 3 -s 500
with compare --engines cursor --reps 5 and MODES=cursor duckdb_native_suites.
Median paired ratios for CPU/wall/bytes, in C6 T6 C21 C23 C41 T17 order.
DF 1.027/.972/.965  .956/1.024/1  .995/.997/1  1.032/1.089/1.005  1.003/.969/1  1.088/.980/1
Duck 1.045/1.035/1.246  .985/.990/1  1.021/1.013/.999  .981/.972/.995  1.050/1.072/1  .991/.989/1
Duck C6 bytes vary with the scan, +17% to +69% in these three pairs.
DF C23 wall ranges 1.073–1.108, T17 CPU 1.039–1.097. Bytes alone explain neither.

DataFusion STREAMS=1 LINK_MS=30 LINK_RATE=104857600, reads/bytes after bind.
C21 163/147681006 → 162/147601205, C23 172/220198595 → 171/211530337.
C41 337/15149315 and k=42 (k,id,w, 32 files) 63/3128373 unchanged.
All 12 local and four remote answer pairs matched. The counts do not isolate
which decision changed wall time. The 4 GiB case shows a risk in extending
a first strip’s wait over every future use before those strips are exposed.
139 scheduler tests plus the loop passed. Fuzz scan, workers and gather 2,000
each, parking 50,000, Loom core 20 and readers 1 passed. No full suite.

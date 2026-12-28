# One ledger per question

A generation owns its samples, skips and outstanding purchases. Tightening replaces
the history. A skip is credited to the generation actually priced. Updating a key
locks just that entry. Pricing uses a copy, and reserving checks the snapshot.

A trip has one remaining exposed wait in scan ns. Only a winner's own inputs can
hide another trip. Charge one page against one flight, discount survival once per
test, and price passive maps on the continuation after the winner. Keep a joint
quote for a shared proof and its first page. Removing it lost first-wave overlap.
Admit companions after required inputs under the read queue lock. Installing a
proof or settling its last strip releases the owner's slots.

A synchronous consumer contributes elapsed time and corresponding input rows,
halving both old totals on each return. DuckDB starts after servicing reads.
DataFusion can hand batches to another task, so its gap supplies no row price.
Keep testing until there is a price or the observed cut is zero. As in ddbc219c2,
a profitable insertion can still follow a required test. Rank every legal first
move with a stable tail, paying shared inputs once even beyond 64 columns.

## Measurements

Ohm release, eight workers, ab.py -w 8 -r 3. Median CPU of 156e772eb
over the sn-moves binaries from f2ef05c54 (same code as 289f196e8).
All ten pairs matched stored hashes. Logs in ../bench/j15plan/ob.

| Host | V-T20 | V-T9 | V-T3 | V-T5 | P-C21 | P-T6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| DuckDB | 0.925 | 1.008 | 0.994 | 0.966 | 0.969 | 1.048 |
| DataFusion | 0.637 | | 0.833 | | 0.994 | 0.982 |

DuckDB P-T6 repeated at 0.998 over five pairs. Walking every surviving
run instead of counting bitmap edges cost 15% on P-T6 on both hosts.
Reinstating bitmap coverage alone gave 0.873 in a direct DataFusion pair.

DataFusion V-T20 against joined26 was 1.017. Against moves the date cut
can precede both advisory lookups, which now compete on the survivors.
Both arms returned 3,339 rows and read 43.12 MB. The counts in cand29
explain the earlier loss. With no synchronous host estimate, positive
cuts already compete together here.

C41 via faraway/run at 30 ms, versus agedsim. Both hashes matched.
Vortex went from 24 to 25 GETs, 6.36 to 7.94 MB, eight to six rounds.
Parquet went from 33 to 35 GETs, 4.94 MB and six rounds on both.
Rounds count the longest chain of non-overlapping requests.

The four files total 1,192 lines before tests, down from 1,363 across
five files. This is above the 1,000-line aim. The bitmap shortcuts
and the shared proof plus first-page quote both earned their place.

116 scheduler and ledger tests passed, including head enumeration
through five terms. The ignored picker timing loop stayed ignored.
Also passed 2,000 generated_cases_on_workers in fuzz, eight core link
tests, seven DataFusion host tests and DuckDB next_topn. No full suites.

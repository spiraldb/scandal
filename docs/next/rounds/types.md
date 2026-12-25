# Region and conditional evidence

A page visit should inspect only the live stretches it intersects. After a page
is rejected, the next visit should cost the same as the first. The false premise
in sn-imply is that advancing candidates also shortens Later. Its rules live
until a cut, which may never happen. Region's separate prefix, tail and lists
also give knowledge a lifetime independent of the rows.

Keep disjoint stretches in row order. Each owns its candidates, proofs, pending
deletes and advice. A boundary divides one stretch. Empty stretches disappear.
An arrival changes only overlapping stretches. Counts are the only premises,
so applying them first discharges implications without evaluating evidence again.

A dictionary should cost one filter over its entries. The number of times we
call prove_values is a poor measure of that work. It assumes each call does
the same work, yet sn-imply also runs the predicate on every nullable depth
before it knows whether the entries even agree. The first-null answer belongs
to the predicate snapshot. Compute it lazily, at most once per depth, only
where an otherwise decisive result could be vetoed. A mixed dictionary needs
none. The earlier sn-imply study already had 80 trials on each side.

## Setup

Working from fb46c843. Reference tests use the sources of b90160f5 and
96baeff8 in target with the same dependencies as this worktree. The reader
audit from f1046ca6 is gated by the audit feature, enabled by reader tests.
Only the test harness and its feature wiring cross the core crate boundary.

## Red tests before changes

- fb46c843, rejected_rows_own_no_facts failed. The exact filter removed 8..10
  but the non-null fact still covered both rows. Asking where that fact was
  missing returned the empty set instead of 8..10. All three audit tests passed.
- b90160f5, implication_152 and implication_153 both produced the right row,
  then failed the dictionary evaluation assertion with 2 instead of 1.
- 96baeff8, rejected_stretches_drop_every_rule kept 100 rules after 100
  rejected two-row pages. Both mixed [1,7] and known-valid [7] failed a
  zero-null-trial assertion, with 1 and 2 trials respectively (the second
  counts the table and the dictionary).
- Direct-field implication_all_orders with the honest superset [7,8] stalled
  waiting for irrelevant evidence or refinement. A zero on the nullable parent
  of x=7 still read 8 bytes at offset 56. The 751-row test, both as a scan
  and in isolation, reported 1.001 expected savings instead of the 0.25 prior.
- Tightening the nullable advice from 10 to 5 left its queued read alive.
  The joint a<b control used zero reads. Moving B's maximum to the field
  read two payloads (8 bytes each) with the same empty output.

## Integration

A stretch covers an interval of root coordinates. Cuts share the immutable
RowSet backing of the crossing stretch. The first write scopes it to its own
interval, so a small prefix never copies a large sparse suffix. A visit finds
its first stretch by binary search. Losing the last candidate drops the
stretch, including its checks and outstanding delete request. Only an open
walk needs conditional proofs. A batch still needs the validity facts used
by tightening. The same recheck runs on a batch and on the parked snapshot.

Counts precede decisions. Only a count can complete a pending proof. Its
ledger credit uses the observation's original kind and whether the row count
was exact. A bought dictionary is assessed once on arrival, without comparing
its entry count to a shrinking candidate set again. Resident ones are sized
at admission. The condition asks for nullable ancestors as well as its field.
Tables can meet at the same visit if their cuts agree.

In the merged tree last_open_row_leaves_its_sibling_without_a_rule failed
with one pending rule instead of zero. A already held on the first row.
B removed just the second, so dropping whole empty stretches alone was
insufficient for a partial exclusion. A surviving stretch now keeps only
rules for its open candidates.

That assertion passed, then cutting between the siblings failed. Both
halves kept (2 facts, 1 rule) instead of (2, 0) on the left and (0, 1)
on the right. A pending rule now has the same representation as a fact,
a claim with its supporting row set. Cuts, skips and child views test
overlap against that set. All three cases passed, including the cut
before any later write scopes the masks.

## Work per rejected page

rejected_stretches_drop_every_rule drives Scan with two-row leaves and no
payloads. The filter is a ≥ 0, or a ≥ 0 AND b ≥ 0. The last field has a
dictionary of [−1]. In the two-column case A has lower bounds of 7 with
zero nulls known only for its first row. In the nullable cases the second
row of each field can be null. Each line gives totals at 1 / 100 / 10,000
pages. The last two columns are assertions on **every** evidence visit.

| Columns | Nullable | Dictionaries | Zone proofs | First nulls | Visits | Stretches updated per visit | Facts + pending rules after each visit on a page |
|---|---|---:|---:|---:|---:|---:|---:|
| A | no | 1 / 100 / 10,000 | 0 / 0 / 0 | 0 / 0 / 0 | 1 / 100 / 10,000 | 1 | 0 |
| A | yes | 1 / 100 / 10,000 | 0 / 0 / 0 | 1 / 1 / 1 | 1 / 100 / 10,000 | 1 | 0 |
| A, B | no | 1 / 100 / 10,000 | 1 / 100 / 10,000 | 0 / 0 / 0 | 2 / 200 / 20,000 | 1 | 1 → 0 |
| A, B | yes | 1 / 100 / 10,000 | 1 / 100 / 10,000 | 2 / 2 / 2 | 2 / 200 / 20,000 | 1 | 3 → 0 |

The three are validity, satisfaction and one conditional proof. The count
of stretches measures distinct stretches receiving evidence. A validity
lookup may also read that same stretch. No rejected page contributes a
fact to a later visit. The first version of the stand-alone count test
expected two conditions on A, which binding combined. I corrected the
fixture and replaced that test with the scan above.

## Scope and checks

Core Rust under scandal-next/src went from 6,745 lines at fb46c843 to
6,870 (+634, −509). Against b90160f5 it is +1,227, −1,111. These are git
diff counts with test files, test-only items and the feature-gated reader
audit removed, including comments and blank lines. The extra state is
the row sets for pending conclusions, the identity of the original
observation for the ledger and the per-snapshot null answers. Later,
Seen, Finding, the prefix/tail distinction and dictionary reruns are gone.
The only scan.rs change uses the batch snapshot for withdrawal. No
resolve.rs or reads.rs changes.

Local tests used Ohm offline, ci with core opt-level 2, defaults and
trust off, six jobs. The generated campaign passed seeds 0–1,999
(6,250 executions, zero skips). Both stalled cases now evaluate the
dictionary once. The two-entry direct-field variant passed all six
orders with and without the extra table. The model checked all prefixes
of 12,000 schedules.

Both simulator oracles passed 5,000 of 5,000 seeds (0–4,999) on the
merged tree. An earlier run crossed a host freeze and each reported
16 timeouts. All 32 completed on the full repeat. All 17 core Loom
models and scripts/check-loom-log.sh passed. a_file_costs_the_same_among_many
hit its threshold for file statistics once. It passed both in isolation
and in another full run. I could not reproduce that failure.

groups_under_one_table_cost_the_same_each initially passed, then failed
intermittently even with serial tests. a_finished_group_does_not_keep_the_whole_table
reproduced the cause with counts. A ten-row batch still held a fact
covering 80,000 rows in 8,000 runs. Subtracting it from the local rows
walked every previous run. The finished batch now takes its own piece
of the evidence once. Only the walk needs a shared sparse suffix.

On the first attempt I also removed the span check on reads. A second
cut of the same group exposed ten rows on the right instead of five.
The packed-row model and the crossing leaf test caught the same error.
A read still scopes a shared view. All seven focused tests passed.

After this change the full core run passed 189 tests including doctests
with 11 existing ignores (late refinement D23, bounded lookahead for
empty projections and nine reporting studies). Both 5,000-seed oracles
and the 17 Loom models with the CI log check passed again.
All 41 reader tests passed across Arrow, DuckDB, Lance, Parquet and Vortex,
including the evidence audit. DuckDB used /tmp/duckdb-cli/duckdb.

## Paired study

The reference is b90160f5. I used the same dependencies, data and
compare host for the two core versions, stock 1.100.0 release, LTO
off, 16 codegen units. The command used `--engine new --workers 1
--io 0 --check` on CPU 4 under quiet.sh. The .p cases use the paged
hits fixture. The five pairs per case alternate AB, BA, AB, BA, AB.
Temporary probes in the two release copies measured thread CPU in
zone proofs, dictionary trials and exact filters, counting nested calls
once. Condition CPU includes all three. The last column isolates
dictionary CPU. These measurements exclude planning and I/O.

All 105 pairs matched on rows and fingerprints. One number means equal
medians. An arrow runs from b90160f5 to this tree. Totals sum the 21
case medians before rounding. Each pass through the cases returned
33,395,905 rows.

| Case | Rows | Reads | Bytes | Dictionaries | Condition CPU (ms) | Dictionary CPU (ms) |
|---|---:|---:|---:|---:|---:|---:|
| one | 1,665,073 | 108 | 41,410,551 | 9 | 22.43 → 22.48 | 0.56 → 0.55 |
| q6 | 114,160 | 224 | 48,581,835 | 27 | 26.11 → 26.38 | 1.02 → 1.08 |
| q1 | 5,916,591 | 108 | 52,756,993 | 9 | 24.82 → 26.01 | 0.89 → 1.12 |
| li_full | 6,001,215 | 148 | 43,981,998 | 0 | 0.00 | 0.00 |
| li_point | 1 | 6 | 1,066,758 | 0 → 1 | 0.30 → 0.44 | 0.00 → 0.15 |
| cb_range | 10,000 | 10 | 677,590 | 1 | 0.64 → 0.65 | 0.02 |
| cb_user | 100 | 318 | 6,777,176 | 0 | 10.79 → 10.98 | 0.00 |
| cb_like | 2,500,000 | 21 | 16,895,481 | 0 | 167.10 → 168.19 | 0.00 |
| cb_full | 10,000,000 | 30 | 22,345,331 | 0 | 0.00 | 0.00 |
| hits_counter | 406,063 | 22 | 19,109,849 | 0 | 2.24 → 2.31 | 0.00 |
| hits_counter.p | 722,688 | 71 | 22,300,610 | 9 | 3.94 → 4.28 | 0.42 → 0.54 |
| hits_user | 3 | 6 | 1,859,429 | 0 | 1.61 → 1.64 | 0.00 |
| hits_user.p | 3 | 42 → 24 | 5,813,227 → 5,670,205 | 8 → 20 | 3.08 → 3.69 | 0.77 → 2.16 |
| hits_like | 95 | 18 | 19,976,111 | 0 | 11.42 → 11.49 | 0.00 |
| hits_like.p | 429 | 74 | 92,579,979 | 1 | 113.39 → 117.32 | 0.36 → 0.38 |
| hits_phrase | 69,354 | 19 | 2,407,308 | 0 | 1.01 → 1.12 | 0.00 |
| hits_phrase.p | 952,934 | 74 | 30,840,148 | 8 | 12.83 → 13.13 | 0.28 → 0.30 |
| hits_adv | 14,174 | 19 | 1,140,558 | 0 | 3.13 → 3.24 | 0.00 |
| hits_adv.p | 23,022 | 99 | 1,965,968 → 1,965,808 | 9 | 9.56 → 9.62 | 0.20 → 0.21 |
| hits_full | 1,000,000 | 37 | 27,601,853 | 0 | 0.00 | 0.00 |
| hits_full.p | 4,000,000 | 102 | 122,573,517 | 0 | 0.00 | 0.00 |
| Total | 33,395,905 | 1,556 → 1,538 | 582,662,270 → 582,519,088 | 81 → 94 | 414.39 → 422.98 | 4.52 → 6.51 |

Eleven pairs differed in reads or bytes. Every hits_user.p pair saved
18 reads and 143,022 bytes. The remaining differences were in cb_like,
hits_adv.p, hits_full and hits_full.p, where physical work varied
between runs of a single binary. The extra 160 bytes saved in the
sum of medians come from hits_adv.p. Its two versions also shared
the same result of 99 reads and 1,965,968 bytes in individual runs.

Condition CPU rose **2.1%**. Summing all cases for each pair index
gave increases of 10.64, 11.79, 8.63, 3.03 and 0.90 ms. The zone,
dictionary and exact filter call totals were 154 / 81 / 685 versus
154 / 94 / 669 in each pass. Dictionary CPU rose **44.0%**. The
6.8% from sn-imply was a different comparison. I reproduced eager
null work and duplicate evaluations on the failing fixtures. The
historical timing does not establish what fraction came from each.

### Why thirteen more dictionaries

I traced sizes on arrival in separate Ohm runs of both versions.
The same dictionaries arrived at the same candidate counts in
li_point and hits_user.p. All were smaller than the 122,880 rows
present when bought. Some were larger than the rows still open
after the counts or bounds arrived. The old test discarded those
dictionaries. Pricing at admission makes the answer independent
of that race.

- li_point evaluated 30,763 entries for 20,480 remaining candidates.
  One entry matched. This extra work saved no reads.
- hits_user.p evaluated 596,214 entries instead of 228,512. Eleven
  of the twelve additional dictionaries ruled out all their rows.
  One had a match. This is where the 18 reads were saved.

Those cases account for 398,465 extra entries and 1.53 ms
of the 1.99 ms dictionary CPU increase. The remaining increase
also occurred on cases with the same number of calls. I could not
isolate its cause. In the separate trace of the ten dictionary
cases the new code made zero first-null evaluations. The trace
had eight hits_adv.p dictionaries versus nine in the release
study. Only the release probes contributed to the CPU table.

Both variable growth tests also passed in isolation under quiet.sh
after the last pair. No wall times are reported.

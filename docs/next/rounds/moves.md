# Leaving a row test out

## First comparison

On joined27 (507bbc531), rank the required tests and the projection
without advice. Try each advisory test at the front of that continuation.
The same page bill covers both uses. A partial cut saves row work, a
whole rejection also saves unpaid pages. Handoff CPU comes from Groups.
There is no price for DuckDB or DataFusion after handoff.

Row and evidence offers use History for probe credit and reservations.
A skip and a completed test each count as one opportunity. Publish a
result even if the stretch produces no output. Keep the row-weighted
counts in Rates and concurrent evidence buyers in Learn. Gallop versus
merge still measures a different operation.

Before test modules in price, finish, learn, evidence and ledger,
1,255 → 1,369 lines (+52, +8, −42, 0, +96). Pricing the projection,
reserving trials, tracking skipped stretches and rejecting old samples
grew the picker. Stopped here before changing shared trips.

Review regressions reproduced before repair. The separate payload of
5,000 winners held 65,792 bytes, while the key already compacted.
The two-key case ran 31 full tests before ranking. Both now pass,
as does tightening with a stale worker publishing last.

### Eight workers

ab.py -w 8 -r 3, cursor 09107938c / 507bbc531, median CPU.
All seven answers matched each other and the joined26 hashes.
DuckDB Vortex T20 0.791, T9 0.845, T3 1.215, T5 1.148, T21 1.011,
C21 0.980 (all files). DataFusion Parquet T9 1.019.

The scan can decline a test that saves the host a lot of work.
Median rows handed over rose from 207,787 to 3,352,466 on T3
and 270,279 to 2,811,594 on T5. The timings include concurrent
stretches that passed while another held the initial trial.
They do not isolate a host cost per row.

Scheduler, ledger and fallible tests passed, including enumeration
through five terms, at most nine tests on 256 misses and recovery
on a change at 128. Also 2,000 generated_cases_on_workers.

## Worker returns and shared trips

Each worker pairs an Output timestamp and length with its next poll.
The ledger's cheapest measured ns per row discounts stalls. A cold advisory
test runs until both sides have samples or the observed cut is zero.
Zero observed cuts cannot save
host work. A gap includes export and whatever happens before the next
poll. It cannot separate a cheap rejected join row from a surviving one.

One instrumented eight-worker DuckDB run on SF1 Vortex, lineitem only.
The gap columns cover batches with a return poll. Test samples include
selection. The two ranges on T20 and T9 each have their own history.

|Query|Minimum gap ns/row|Median|Observed cut|Test ns/row|
|---|---:|---:|---:|---:|
|T20|23.4|57.6|0.061%, 0.070%|38.7, 38.5|
|T9|53.8|86.5|0.020%, 0%|3.8, 3.9|
|T3|284.1|842.7|94.1%|12.6|
|T5|146.3|387.6|96.9%|6.7|

The first buyer prices a shared map over its visits. The winner pays
the exposed wait. Remaining offers can spend bandwidth now to avoid
a later wait if the stretch survives. Companions subscribe to bytes.
Their decoding still needs demand. For a flight already under way the
estimate uses the latest issue time, so out-of-order landings can make
the remaining wait optimistic.

The independent map test now gets [0, 100]. A 500 kB second page
rides a 30 ms trip and stays behind at 100 µs. Seed 13 can finish
while a speculative read is still in flight. The generator checks the
read was speculative at issue and a late completion cannot reopen the
scan. 116 targeted tests and 2,000 generated_cases_on_workers passed.
The same five files before test modules total 1,363 lines.

Eight workers, ab.py -w 8 -r 3, median CPU b460576e0 (including
joined28 through 5e213e6f9) / joined27 507bbc531. All eight hashes
matched. These ratios include the merge. T3 and T5 handed DuckDB
207,787 and 270,279 rows in every pair. DataFusion T3 handed over
265,141 to 2,433,460 rows depending on the timing of the polls.

|Host and format|T20|T9|T3|T5|T21|C21|
|---|---:|---:|---:|---:|---:|---:|
|DuckDB Vortex|0.790|0.868|0.935|0.901|0.945|0.969|
|DataFusion Parquet||0.876|0.903||||

One run each via DataFusion object_store, 30 ms, 100 MiB/s.
Compare 3ff57abad (waitsim) with b460576e0 (agedsim) in
/mnt/nvme/sn/bench/faraway. Rounds count the longest sequence of
non-overlapping requests including discovery. Wall time is noisy.

|Query|Format|GETs|MB|Rounds|Wall ms|
|---|---|---:|---:|---:|---:|
|C41|Vortex|37 → 24|6.363 → 6.360|10 → 8|421 → 350|
|C41|Parquet|30 → 33|4.940 → 4.940|8 → 6|336 → 264|
|T3|Vortex|113 → 107|49.842 → 49.842|15 → 14|742 → 762|
|T3|Parquet|219 → 218|65.793 → 65.793|22 → 21|1048 → 1136|
|T14|Vortex|62 → 62|43.878 → 43.878|7 → 7|598 → 608|
|T14|Parquet|183 → 166|70.695 → 73.177|13 → 11|939 → 955|

All six answers matched. C41 saved two rounds on either format with
essentially the same bytes. T3 and T14 showed no wall gain in this
pair. On Parquet T14 the new requests covered 2.84 MB of lineitem
outside the old spans, including gaps up to 355 kB. They omitted
0.36 MB of the old spans. The net cost was 2.48 MB for 17 fewer GETs.

From the worktree, the local scripts under /mnt/nvme/sn/bench/mergefn
were `bash gap/last` for DuckDB and `python3 gap/last.py T3` or
`T9` for DataFusion (use absolute script paths). From the worktree
run `python3 /mnt/nvme/sn/bench/faraway/run agedsim C41 T3 T14`
for the simulated link. Timings used Ohm release builds without LTO.

# Both hosts on the new engine

Branch `ngates/sn-switch`. The plan is `docs/next/switch.md`. The switch is `scan::Engine` in
`Scan::open`: `SCANDAL_NEXT_ENGINE=owner` for a process, `SET scandal_next_owner=true` in DuckDB.
No wall times: the machine is shared.

## What runs

| check | present engine | new engine |
|---|---|---|
| core tests, the judge's 17 scenario tests | | pass |
| judge, fresh seeds: scan 100,000; reference 100,000; parallel 3,000 each at 2, 8, 32 workers | | clean |
| core Loom model (`link`'s landing only) | | pass |
| `scandal-next` lib with `audit` | 482 pass | |
| DataFusion host tests | all pass | all but `the_last_stream_cancels_the_scan` |
| DuckDB workspace tests | all pass | all pass |
| DataFusion, 65 queries for rows, Parquet and Vortex, 1, 8, 32 partitions, each scan with its own bank | | 390 of 390 equal |
| DataFusion, the same on the bank of the process | | 390 of 390 equal |
| DuckDB, 65 queries for rows, Parquet and Vortex, 1, 8, 32 threads | | 390 of 390 equal |
| Both hosts again at 8 workers, with the link timed from the reader | | 260 of 260 equal |

The 65 queries are ClickBench 0 to 42 and TPC-H 1 to 22, through
`crates/scandal-next-datafusion/examples/pairs.py count`, against DuckDB's own answer.

## What fails, by cause

`the_last_stream_cancels_the_scan` (DataFusion, `tests/end_to_end.rs`). `Stats.reads` and
`Stats.bytes_read` are zero for a scan on a shared bank: the core counts neither where it issues
a read. With a bank of its own the scan counts them and the test passes.

`next_returns_blocked_for_http` (DuckDB) asserted that a remote read leaves the step as DuckDB tasks.
With a device the worker parks and the device reads through the query's file system. The test accepts
either and compares rows over HTTP on both engines.

## Faults the judge found in the engine

A slot dropped outside the gate was forgotten only at the next exit, so an ask that entered first
took over its failed read. `Gate::enter` forgets dropped slots too. Seeds 3006645 and 3087091 are
pinned in `a_failed_read_goes_with_the_last_slot_that_asked_for_it`.

Parallel seed 2002289 at 32 workers fails with "debt outside head" in about one run of seven. It
fails the same way before the slot became its own owner. Not repaired here.

## Reads and bytes against the present engine

Summed over the 65 queries, the new engine against the present one:

| host | format | workers | reads | bytes |
|---|---|---|---|---|
| DuckDB | Parquet | 1, 8, 32 | 2.23, 2.15, 2.16 | 1.01, 1.20, 1.02 |
| DuckDB | Vortex | 1, 8, 32 | 1.42, 1.27, 1.43 | 0.98, 1.11, 0.99 |
| DataFusion | Parquet | 1, 8 | 2.39, 2.16 | 1.13, 1.09 |
| DataFusion | Vortex | 1, 8 | 1.37, 1.30 | 1.02, 1.03 |

Two causes, both found by counting in `Gate::issue` and at `Ask::Slots`, neither in a device or a bank:
the counts are the same with a bank for each scan.

**More reads: a region asks for one piece at a time.** TPC-H 1 on Parquet, 8 partitions: 936 reads
against 146. The planner makes 14 asks for a region of 7 columns, 1 to 3 slots each: the dictionary of
a column, then its pages, then the next column, going by the offsets and sizes of the reads. Each ask parks the region for its own bytes, so a
parked region has 1.2 missing pieces on average and the pieces of one row group, which lie end to end
in the file, are never missing together. Of 902 reads, 706 begin where another ends. Of 1,001 places
where `issue` ended a read, none had a gap of zero: it joins what it is shown.

**More bytes: a slow reader thread counted as a slow link.** ClickBench 9 on Parquet, 8 partitions:
in one traced run of two rounds 44 MB wanted and 137 MB read; 394 joined reads carried 27 MB wanted in
119 MB. `issue` joins across a gap shorter than the link's round trip in bytes. The round trip was
measured from issue to landing, which includes the wait for a reader thread and for a processor: its
median was 792 KB and its largest 117 MB, on a local file.

A reader says when it takes a read (`Read::take`, which gives the only value that can be completed), and the link is timed from there. The time from
issue to landing still feeds the wait of a region (`Link::mean_ns`). Two release binaries that differ
only in this, run in turn, DataFusion on the process bank, bytes read for ClickBench 9 (22,165,850
wanted):

| partitions | runs | timed from issue | timed from the reader |
|---|---|---|---|
| 1 | 3 | 22.2 MB in all | 22.2 MB in all |
| 8 | 6 | 23.2 to 30.4 MB, none at the wanted bytes | 22.2 MB in five, 24.8 MB in one |
| 32 | 6 | 22.6 to 43.1 MB, none at the wanted bytes | 22.2 MB in five, 22.5 MB in one |

TPC-H 1 reads 52.3 to 52.5 MB either way (one run of twelve at 55.8 MB before, none after) and its
reads do not change (806 to 934): those are the planner's. Two runs of twelve still pad. Not traced:
a reader that loses its processor during a read would still count as the link.

## On the joined commit (e650e7e4 and the two commits after it)

`f47cdea0`, release, DataFusion on the process bank, both engines in turn.

| query | partitions | runs | new engine | present engine |
|---|---|---|---|---|
| ClickBench 9 | 8 | 6 and 2 | 248 reads, 22,165,850 bytes in all six | 248 reads, 22,165,850 bytes |
| ClickBench 9 | 32 | 6 and 2 | 248 reads, 22,165,850 bytes in all six | 248 reads, 22,165,850 bytes |
| TPC-H 1 | 8 | 2 and 1 | 520 and 522 reads, 52.34 MB | 135 reads, 52.33 MB |
| TPC-H 1 | 32 | 2 and 1 | 554 and 562 reads, 52.34 MB | 203 reads, 52.34 MB |

ClickBench 9 no longer pads: twelve runs of twelve read the wanted bytes, so nothing was traced. With
the bridge rule of `ngates/sn-remote` (a gap no larger than its neighbours) the two runs of twelve
that padded on `666a76bc` are gone. TPC-H 1 still has the planner's reads by column;
`ngates/sn-together` is not in this commit.

Checks on `f47cdea0`: core tests 15 binaries pass; `scandal-tokio` device tests 16 pass;
`scandal-next` with `audit`, library 566 pass and 8 integration binaries 602 pass; DataFusion host
tests 26 pass on each engine (`the_last_stream_cancels_the_scan` among them); DuckDB device tests 9
pass, `next::` 7 pass on each engine. All reader crates and both hosts check with all targets.

## Not run

On `f47cdea0`: the 65 queries for rows, fresh judge seeds, Loom, the whole DuckDB workspace, the
paired timing of the two engines.


Reader crates, `scandal-next` integration tests, `generated_cases` at 2,000, `gate.sh`, clippy,
remote files in the 65 queries, the audit columns of `pairs.py` (hosts print no recipes or held
bytes).

# Cursor trial on joined6

Separate execution path. The control at 0186e649 remains the oracle. The first models exercise
prefix ownership, last finish, terminal publication, sleep and late coverage.

Stage 1 passed sleeping callers (1/2/8/32, one departing), panic and four
Loom models at two preemptions (89/29/63/4 schedules for takers, sleep,
cancel and late ends). Model the Crossbeam FIFO contract with Loom's mutex.

The unbounded Loom run passed too (98,376/1,024/490/4 schedules).
Stage 2 passed twice. At 1/2/8/32 seats, 16,384 zones of 64 rows give
8,589,410,304 on both the joined scan and cursor, zero payload, at most
one partial per active seat. The control is driven in random seat order.

Stage 3. The original SF1 Vortex lineitem plan, decimal Q6 revenue sum
123141078.2283, equal at 1/2/8/32 workers with random yields, natural
ends and 8191 and 3001 row caps. The staggered test has a 3-row cap,
11/24 and 7/17/27 page ends, zones accepting and rejecting one page
apiece, one shared test read and three output reads. Both paths give 171.

The host uses the existing lattice control and a pinned image. The duel
example on ngates/sn-duel drives DataFusion leaves and cannot drive this
cursor. Use the same file, filter from compare, SumV2 over decimal
multiplication and synchronous span completions. Read counts are calls
into the host, including metadata, excluding the common footer. The
control coalesces. Cursor uses one request per stated span. No pending
device time in either arm. Idle is summed park time with no runnable
work. Takes on the control are successful turns including issue.

Build the cursor example in scandal-next-vortex with Ohm, defaults off,
both trust flags unset for custom-labels, release, LTO off and 16 codegen
units. Run CASE WORKERS check, or pass 5 for alternating paired timings.
Medians by metric under quiet.sh on node 1. CPU and wall in ms. Whole
process Callgrind Ir separately with CALLGRIND=1 to skip rustix CPU
clock initialization under Valgrind. The instruction schedules are
serialized and need not match the native schedules.

Stage 4 projects through the same covered handoff. V-T2 uses the
partsupp leaf with both IN sets built before the scan from region, nation,
supplier and part. This reproduces the two fixed join filters as exact
membership expressions, without DataFusion's dynamic wrappers. All 642
triples match. The duel replay has no V-LIKE so use the lattice example's
SearchPhrase LIKE '%a%' projecting RegionID on hits_0.vortex, 2,792 rows.
Both compared sorted full values, with duplicates, at 1/2/8/32 workers
at natural ends and caps of 8191 and 3001 with random yields.

P-T6 on SF1 passes the same oracle matrix, 392 spans, 48,057,547 B.
A packed chunk is a single outer page. The landing walks its local page
plan under the selection and shares dictionary dependencies by cell
identity. No page index or speculative read. These are synchronous image
hits, with no outstanding flights or network model.

P-hits uses both Parquet files, 18 whole groups. A single private 1 GiB
bank funds all columns of the earliest group before any are offered.
After pack, discard the input references, deliver to the host, refund
and start the next group. The correctness host retains batches outside
the bank. It checks dense positions and compares every Arrow column in
source order, 2,000,000 rows x 105 columns, at 1/2/8/32 workers with
random yields. A timed consumer discards batches immediately. No tiny
subdivision of these packed groups. Both read 288,641,363 bytes.

The first P-hits run made 1,890 image requests per scan. The funded
handoff now gathers the mandatory spans of its pages and dictionaries,
joins overlapping and touching ranges of the same object, then releases
the backing after pack. Same 288,641,363 bytes, 18 calls. A second
queue offers another test on an undecided stretch only when ready work
runs dry. Test masks are intersected with the newest selection. Output
and test requests subscribe to the same maker. Repeated all five
control comparisons at all four worker counts after both changes.

## Final checks and scope

The final unbounded Loom run explored 158,974 two-taker schedules,
1,024 sleep/publish, 1,435 cancel/finish and 4 late-ends schedules.
SCANDAL_CASE_COUNT=2000 passed against Serial on pairs of staggered
columns with intersecting predicates, reordered output columns and
1–19 row caps. A two-seat test holds the first page read open until
the spare test has finished. The intersection survives and projection
does not fetch the page again.

The prototype walks flat, known outer ends. The late installation
protocol is modeled in core. The file walker installs these ends up
front. It uses a single column per infallible predicate, up to one
machine word of seats and a synchronous image reader. No asynchronous
Link or issue pipeline, general memory policy, dynamic bounds, deletes,
limits or top N. The ten-handoff floor applies to zone units. Other
work can go down to one page or one precomputed row interval, including
single-page continuations. Only dense handoffs use the private bank.
Other decoded pages may live until the scan is dropped.

## Paired timings

The native arms alternate in one process per case and worker count,
reversing order between rounds. Five rounds, three for P-hits, in one
quiet.sh session. Independent medians. Wall and process CPU include
scan setup, driving, joining workers and collecting partials. They
exclude image preload, opening the file, binding, Q2 build sides,
thread creation and comparing or finalizing results. Workers really
park. Parked is summed worker ms for no runnable work. The host has
no delayed reads and no blocked output consumer. The worker count of
32 oversubscribes the 16 hardware threads on the node.

Out counts aggregate partials or projected batches. Bytes and reads
measure the image interface, including any coalescing. Takes count
different units in the two engines. Ir counts instructions in a separate
whole-process Callgrind run per arm, including startup and Q2 build
sides, with no result checks. Ir is not a hardware counter over the
timed interval.

| Case workers arm | Wall ms | CPU ms | Takes | Wakes | Parked ms | Out | Reads | Bytes | Ir |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| V-T6 1 control | 38.92 | 38.89 | 17 | 0 | 0.0 | 1 | 129 | 34536408 | 253,921,753 |
| V-T6 1 cursor | 60.02 | 60.01 | 459 | 0 | 0.0 | 1 | 131 | 34538732 | 278,213,671 |
| V-T6 8 control | 14.18 | 49.44 | 93 | 35 | 62.63 | 8 | 102 | 34536516 | 254,654,150 |
| V-T6 8 cursor | 10.5 | 66.66 | 529 | 34 | 10.6 | 8 | 131 | 34538732 | 355,753,314 |
| V-T6 32 control | 11.75 | 68.56 | 140 | 135 | 246.23 | 12 | 113 | 34536472 | 254,991,350 |
| V-T6 32 cursor | 9.78 | 97.44 | 545 | 156 | 123.78 | 23 | 131 | 34538732 | 377,714,869 |
| V-T2 1 control | 29.1 | 29.09 | 47 | 0 | 0.0 | 7 | 21 | 3128500 | 282,657,635 |
| V-T2 1 cursor | 29.94 | 29.92 | 77 | 0 | 0.0 | 7 | 23 | 3130700 | 301,023,929 |
| V-T2 8 control | 27.14 | 32.34 | 49 | 40 | 180.98 | 7 | 20 | 3128500 | 282,969,438 |
| V-T2 8 cursor | 19.76 | 31.96 | 87 | 41 | 123.54 | 7 | 23 | 3130700 | 292,584,216 |
| V-T2 32 control | 29.13 | 37.56 | 49 | 73 | 832.57 | 7 | 20 | 3128500 | 283,354,277 |
| V-T2 32 cursor | 21.51 | 38.95 | 87 | 125 | 591.26 | 7 | 23 | 3130700 | 292,899,913 |
| V-LIKE 1 control | 5.63 | 5.62 | 15 | 0 | 0.0 | 2 | 7 | 902140 | 49,772,572 |
| V-LIKE 1 cursor | 4.46 | 4.46 | 16 | 0 | 0.0 | 2 | 7 | 902140 | 39,053,748 |
| V-LIKE 8 control | 3.99 | 6.14 | 15 | 21 | 23.39 | 2 | 7 | 902140 | 49,968,266 |
| V-LIKE 8 cursor | 3.04 | 5.13 | 16 | 33 | 17.45 | 2 | 7 | 902140 | 39,143,437 |
| V-LIKE 32 control | 6.07 | 10.03 | 16 | 46 | 133.96 | 2 | 7 | 902140 | 50,298,059 |
| V-LIKE 32 cursor | 4.7 | 9.32 | 16 | 102 | 94.04 | 2 | 7 | 902140 | 39,457,135 |
| P-T6 1 control | 384.1 | 384.0 | 863 | 0 | 0.0 | 49 | 412 | 48063667 | 2,949,111,848 |
| P-T6 1 cursor | 174.9 | 174.87 | 549 | 0 | 0.0 | 1 | 392 | 48057547 | 1,151,517,881 |
| P-T6 8 control | 65.38 | 321.2 | 753 | 247 | 183.79 | 49 | 437 | 48066472 | 1,383,440,303 |
| P-T6 8 cursor | 34.33 | 226.76 | 621 | 32 | 7.08 | 8 | 392 | 48057547 | 1,150,959,518 |
| P-T6 32 control | 57.66 | 567.35 | 827 | 520 | 657.96 | 49 | 670 | 48090433 | 1,391,113,776 |
| P-T6 32 cursor | 34.47 | 357.72 | 641 | 133 | 137.26 | 23 | 392 | 48057547 | 1,155,257,867 |
| P-hits 1 control | 1086.13 | 1085.55 | 54 | 0 | 0.0 | 18 | 18 | 288641363 | 6,080,408,585 |
| P-hits 1 cursor | 1030.09 | 1029.9 | 1934 | 0 | 0.0 | 18 | 18 | 288641363 | 6,014,058,954 |
| P-hits 8 control | 194.14 | 1202.57 | 45 | 20 | 361.07 | 18 | 11 | 288641363 | 6,089,849,243 |
| P-hits 8 cursor | 247.2 | 1109.12 | 1979 | 407 | 809.33 | 18 | 18 | 288641363 | 6,010,453,132 |
| P-hits 32 control | 183.01 | 1781.26 | 45 | 67 | 3949.05 | 18 | 14 | 288641363 | 6,087,683,675 |
| P-hits 32 cursor | 257.77 | 1387.22 | 2031 | 1745 | 6625.94 | 18 | 18 | 288641363 | 6,009,227,341 |

P-T6 and V-LIKE used less CPU and wall time at every worker count.
V-T6 paid more CPU at every count, losing at one worker and winning
on elapsed time at eight and 32. V-T2 was within 5% at one worker.
P-hits was slower at eight and 32 despite lower CPU. At 32 it parked
2,677 more worker ms across a scan. Only one wide group can be in
progress, with a wake wave for every group.

The P-hits control Ir samples came from the stage-four binary before
the cursor combined touching spans. The control path was unchanged.
All native pairs used the same final Ohm binary.

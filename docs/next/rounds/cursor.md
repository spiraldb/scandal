# Cursor trial on joined6

Separate execution path. The control remains the oracle. The first models exercise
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

# DataFusion local reads

Linux perf_event_paranoid=4 denied perf stat. At one partition the first paired
Parquet run went from 565 to 5,128 voluntary switches for about 4,380 reads.
Vortex minor faults rose from about 21k to 37k (child getrusage medians).
Task migration snapshots (5 ms sampling, old to loop) went from 41 to 19 for P and 29 to 192 for V. Short-lived workers can escape sampling.
This implicates handoff and allocation. Hardware cache misses remain unmeasured.

One shared checked descriptor lets any poller try one positional read per turn
within its existing budget. A miss or short read travels with its buffer to a
blocking reader, which finishes the suffix before pulling again. Only a waiting
partition polls Notify. No read predicts the next page's residency.

The descriptor pins the inode. Checking its revision after the complete read
covers both a changed reopen and an in-place edit before publication.
Linux 7.0 [ext4](https://github.com/torvalds/linux/blob/v7.0/fs/ext4/inode.c#L5673-L5775)
and [XFS](https://github.com/torvalds/linux/blob/v7.0/fs/xfs/xfs_iops.c#L642-L731)
get ordinary attributes from the resident inode. This does not bound lock or
security hook latency. A cache hit alone gives no such guarantee on
[NFS](https://github.com/torvalds/linux/blob/v7.0/fs/nfs/inode.c#L925-L1010)
which can revalidate remotely, [FUSE](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dir.c#L1384-L1470)
which can ask its daemon, or [overlay](https://github.com/torvalds/linux/blob/v7.0/fs/overlayfs/inode.c#L151-L225)
which delegates to the backing filesystem. Those stay on the pool.

### Blocking path and cold cache

Release Ohm, SF1, one partition. In a diagnostic build of the loop with inline
disabled and Config.reads capped at 1 and 16, median whole-child voluntary
switches / minor faults per reported read (three runs) were P 1.51 / 5.22
and 1.11 / 5.04, V 1.23 / 165 and 4.93 / 243. These are caps, not sustained
queue depths. Counts include decode, export and runtime workers. This does
**not** establish substantially less than one wake per read. A blocking
reader pulls again before replenishing demand. The partial buffer is reused
for the suffix. On completion the scan owns it, so the reader cannot reuse
it for a later read. There is no uncharged spare pool.

Three alternating cold pairs with POSIX_FADV_DONTNEED on private copies
before each launch, load 31–33. Median wall / CPU ms, loop then inline,
P 631 / 891 → 670 / 838 and V 191 / 353 → 204 / 362. Answers matched.
Physical work also changed (P about 4430 vs 6971 reported read calls
including retries). On ext4 3000 random cold 12 KiB NOWAIT refusals cost
15.7 µs thread CPU each including clock overhead, followed by 247 µs
elapsed for pread. No XFS mount measured. A separate traced P process
including warmup had 1915 EAGAINs on the poller, no blocking pread there.
Median traced EAGAIN 55 µs, maximum 2 ms. NOWAIT avoids waiting for page
data but does not guarantee uninterrupted polling.


### Reader lifetime

I kept the inline attempt plus the existing pull loop. The initial blocking
validation lends the descriptor for a single local file. In an earlier V8
trace, waiting for the first read instead dispatched a burst to the pool
(14 blocking reads and 6 inline versus 5 and 10 on old). Moving the handoff
into validation restored the original 40 reported calls and removed the
wall regression. The poller allocates and uses the same buffer on a hit.
A V1 diagnostic with one glibc arena reduced steady-reader minor faults
from 37184 to 25076. This implicates allocator reuse, though scheduling and
read sizes changed too. No process allocator setting or buffer pool shipped.

In a P1 diagnostic of steady readers, 2764 of 4335 landings left no queued
spans. Another 442 had spans but no demand. Only 39 could issue multiple
reads. Median observed wait was 15 µs versus 62 µs of work per read.
Scheduler::need subtracts ready work and in-flight reads from that wait,
and schedule stops admitting more groups when queued requests cover need.
So short bursts originate in the engine. A deeper host queue cannot help.
The scan also deliberately delays projection reads until filters finish.

The steady experiment parked readers without handles on a condition variable,
sending invitations only to registered sleepers. The isolated benchmark
gave them the pool until completion. In an early mixed experiment missed
inline reads always dispatched another reader. A cold P1 run occupied all
512 blocking slots and had to be stopped. The mixed measurements below
give those continuations to parked readers first. A separate variant required
a second blocking task to have run before permitting a reader to stay.
It still dispatched 722 tasks on P1. None of these parking protocols shipped.

With 13 dispatches for 4366 reported P1 reads the steady variant still
had 5082 switches and used 624 ms CPU against inline's 545. Adding parking
to inline had no repeatable advantage. V8's 35 ms CPU difference in the
four-way trial falls within 13% repeat variation. The separate comparison
without instrumentation was within 4% of old across all six CPU medians.
The cold sample favors steady P and does not establish a universal winner.

Ohm release, SF1 lineitem. P selects 562 rows by part key from Parquet
repacked at 2048 rows per group. V aggregates 14 columns in Vortex.
Four alternating warm runs, one cold run per cell after file-only eviction.
Load 14–16. Sorted answers agreed. Compare within each table only.
The experimental arms counted invitations and reuse. Steady also checked
whether the optional demand trace was enabled after each landing.

Wall ms / process CPU ms / context switches / page faults. Child getrusage includes setup and export. The clocks cover planning and collection.

|Warm|Steady|Inline|Both|9252eae4a|
|---|---|---|---|---|
|P1|533/624/5082/21894|528/545/577/21878|543/558/580/21856|521/534/644/21892|
|P8|259/1001/8900/23435|253/897/6034/23317|255/886/5623/23239|249/857/6433/23218|
|P16|248/1053/9438/24421|238/1056/8980/24062|239/1038/7608/23887|237/1035/9526/23926|
|V1|184/282/1784/34305|212/230/190/19402|210/222/243/17665|214/230/176/20386|
|V8|88/346/2369/49480|85/365/1640/49428|85/330/1289/49464|85/333/1826/49264|
|V16|82/383/1476/52594|83/391/1088/52571|81/377/1076/52512|82/385/1049/52498|

|Cold|Steady|Inline|Both|
|---|---|---|---|
|P1|566/810/9429/22040|651/844/9245/22051|648/806/9402/22285|
|P8|262/1188/10740/23961|296/1286/15518/23793|294/1271/13164/25517|
|P16|263/1269/13614/25837|282/1393/18137/26570|259/1330/18925/25887|
|V1|192/392/1931/37408|216/378/3937/37651|233/308/879/26463|
|V8|104/386/2019/49719|113/429/2931/50019|111/421/862/49808|
|V16|105/464/1663/52673|114/505/5577/53478|96/441/770/52533|

|Warm without counters|9252eae4a|Committed|
|---|---|---|
|P1|515/527/608/21894|520/534/566/21846|
|P8|253/859/6572/23216|251/872/5984/23272|
|P16|238/1027/9668/24006|237/1043/9148/23942|
|V1|211/226/224/22532|211/230/212/20220|
|V8|86/338/1220/49332|86/342/1098/49162|
|V16|85/401/1062/52486|85/416/1066/52484|

Fourteen targeted host tests passed, including 3000 files, in-place mutation,
partial continuation, and two scans on one blocking thread with a consumer
paused. The worker generator passed 2000 cases. Loom passed the queued-reader
model and a temporary model of offer, wait and close in the discarded arm.
No full suites or clippy.

## Retained values — design question

On SF1 original Parquet, P returns 562 rows. A temporary tagged allocator
tracked requested bytes allocated inside each operation and still live on
return, including owners later shared or exported. One partition. These
sums across calls are neither peak memory nor a bill to add to existing
array charges. Some allocations may belong to runtime caches.

| Operation | Calls retaining bytes | Sum | Largest | Still live after collect |
|---|---:|---:|---:|---:|
| P root plan | 3 | 358691 | 358643 | 358619 |
| P child plans | 341 | 497888 | 4868 | 0 |
| P zone tables | 9 | 165184 | 69080 | 81800 |
| P page indexes | 62 | 20192 | 376 | 0 |
| P pages | 194 | 146702310 | 1255042 | 139082988 |
| P dictionaries | 194 | 25841152 | 549664 | 0 |
| P filter including masks | 49 | 772496 | 15816 | 0 |
| V partial creation | 1 | 7240 | 7240 | 0 |
| V accumulation | 12 | 73220 | 9160 | 320 |

No direct charge at these transitions. The 194 dictionaries declared
118328136 bytes. Using those weights would count unrelated bytes, and
some buffers already have a charge through reads or decoded arrays.
The two Ready arms in evaluation/pages.rs discard weights. plan::Value is
Arc<dyn Any>. A format can hold a cloned buffer in a closure, expose a
one-byte slice, then drop the Value before the last clone. No inspection
at Ready can establish backing identity, capacity or last release.
The same issue applies to growing aggregate state and opaque foreign owners.

A second failure occurs even for arrays. scheduler/memory.rs compares
visible address intervals. Disjoint slices of one new allocation can each
claim its capacity. Conversely Vortex f76cabae returns the visible length
for an external owner of unknown capacity. bytes::Bytes can itself arrive
already sliced. The existing paid read buffer solves the last-drop part
for reads by attaching the charge to the underlying owner.

May we require every retained allocation to carry its own transferable bank
charge, with an owner contract for foreign buffers and mutable state, even
when this changes format and accumulator APIs? That would let aliases share
one charge, transfer it to a cache, and refund on the actual last drop.
A wrapper around Value alone cannot enforce that lifetime.

## Plan defaults, initial inventory

* policy.rs sets 16 KiB runs, 32768 batch rows, 65536 split rows,
  1/32 trial share and ten rows per entry. plan.rs uses the run size
  for both fixed-stride and variable-size grouping. The 40-bit object
  stride is an address encoding constraint. Config starts with one worker,
  unlimited batch, eight reads, 1 GiB and local 100 µs / 3 GB/s or remote
  30 ms / 1 GB/s priors. ledger.rs caps the averaging denominator at 8.
  This is a first pass. No defaults changed.

## Scaling baseline

Program.rates clones three maps on every RCU update or retry in planning.rs
and scheduler/evidence.rs. A temporary timer around those clones on SF1
Vortex counted the following calls and aggregate elapsed microseconds.
One run with tracing, including any descheduling inside a clone. Process
CPU includes trace overhead. No comparison between builds is implied.

| Query | Partitions | CPU ms | Clones | Entries copied | Clone µs |
|---|---:|---:|---:|---:|---:|
| Q1 | 1 | 541 | 25 | 222 | 81 |
| Q1 | 4 | 521 | 94 | 911 | 276 |
| Q1 | 8 | 605 | 184 | 1809 | 549 |
| Q1 | 16 | 718 | 190 | 1862 | 527 |
| Q6 | 1 | 113 | 19 | 137 | 32 |
| Q6 | 4 | 141 | 24 | 147 | 50 |
| Q6 | 8 | 148 | 23 | 144 | 52 |
| Q6 | 16 | 173 | 19 | 128 | 49 |

Cloning took under 0.6 ms in each run. This does not measure publication
or reclamation. No concurrency changes or after measurements for this step.

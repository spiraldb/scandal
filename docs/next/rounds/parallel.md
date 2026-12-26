# Where the parallel scan spends CPU

**The original hosts differed.** In 6ee5f25b the present worker receives and discards
each batch. Joined wakes a separate drain thread (the caller), clones the
array and drops both references there. Both have two dedicated LocalQueue
readers with the same reuse bins. Only joined splits packets and also
invites idle scan workers to read, with empty bins on every attempt.

Both now drain on workers and share the same two-reader policy. Only
lineitem LIKE reached the 5% CPU target at eight workers. See the
[final pairs](#final-pairs). The 50% instruction advantage reverses on
the full file even in Serial.

## Before changes

SF30 lineitem Parquet 50%, LIKE and all 100 ClickBench Parquet files 1%.
P is present and J joined. Same Ohm 1.100.0-18 lattice binaries as the
[single worker study](single.md), release, LTO off, 16 units. The separate
join-counts build checked ordered values at every width (89,987,369,
51,428,430 and 1,005,457 rows, 734, 2,930 and 1,800 codec calls each).
Each timing session used quiet.sh on node 1 with a timeout of at most 108 seconds, raised glibc
mmap/trim thresholds 10^9/10^10. Compare engines within each width.

CPU ms. Replay is the median of three cpu mode thread clock pairs after
warmup with resident bytes and zero engine clocks. Hits sums 100 individual
file replays by round. The threaded harness uses a single directory scan.
Process CPU is CLOCK_PROCESS_CPUTIME_ID. Remaining times are user/system
from getrusage(RUSAGE_THREAD) on each thread between consecutive stdout
results, including the boundary probe. The four reader threads include the
two inactive ones. There are no other threads (other 0/0). V/I are voluntary
and involuntary switches. The observer sends one signal per thread after
each scan, so switches include re-parks. First printed scan omitted for a
clean delta. Means over the next two pairs, rounded independently.

| Query | W | Engine | Replay | Process | Scan U/S | Readers U/S | Host U/S | Faults (minor) | V/I |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| half | 1 | P | 306.9 | 281.2 | 257.7/3.0 | 7.4/13.0 | 0.2/0.2 | 50 | 726/1 |
| half | 1 | J | 328.0 | 383.9 | 321.7/15.1 | 9.2/22.8 | 9.2/6.3 | 9 | 2750/0 |
| half | 2 | P | 306.9 | 307.6 | 282.9/4.5 | 8.7/11.4 | 0.1/0.2 | 91 | 918/2 |
| half | 2 | J | 328.0 | 396.9 | 334.3/24.8 | 11.3/12.5 | 12.7/1.7 | 98 | 2795/1 |
| half | 4 | P | 306.9 | 322.5 | 297.4/6.0 | 5.4/13.6 | 0.2/0.2 | 84 | 954/1 |
| half | 4 | J | 328.0 | 435.0 | 377.3/22.2 | 4.9/17.1 | 9.5/4.4 | 130 | 2962/2 |
| half | 8 | P | 306.9 | 348.2 | 324.5/5.5 | 6.0/12.2 | 0.2/0.4 | 71 | 1094/0 |
| half | 8 | J | 328.0 | 470.6 | 419.5/19.5 | 7.0/13.0 | 8.0/4.3 | 150 | 3821/1 |
| like | 1 | P | 1807.2 | 1805.0 | 1649.6/25.5 | 46.9/82.9 | 0.3/0.2 | 28 | 6063/7 |
| like | 1 | J | 1677.5 | 1942.0 | 1670.3/83.1 | 53.7/88.8 | 31.2/15.4 | 63 | 8150/8 |
| like | 2 | P | 1807.2 | 1864.2 | 1705.9/29.0 | 38.7/90.6 | 0.2/0.2 | 22 | 5905/10 |
| like | 2 | J | 1677.5 | 2043.9 | 1819.5/69.7 | 44.0/76.0 | 25.3/9.8 | 94 | 8166/12 |
| like | 4 | P | 1807.2 | 1863.8 | 1721.1/34.1 | 31.2/77.5 | 0.3/0.2 | 156 | 5906/6 |
| like | 4 | J | 1677.5 | 2211.5 | 1981.6/92.6 | 35.3/69.4 | 20.7/12.3 | 126 | 10040/20 |
| like | 8 | P | 1807.2 | 2255.6 | 2086.8/53.0 | 35.8/80.1 | 0.3/0.3 | 211 | 5188/60 |
| like | 8 | J | 1677.5 | 2230.8 | 1972.0/129.8 | 31.5/67.2 | 21.0/10.0 | 64 | 13526/7 |
| one | 1 | P | 1157.3 | 1388.9 | 1064.3/11.5 | 62.2/250.9 | 0.3/0.2 | 0 | 3063/6 |
| one | 1 | J | 1105.8 | 1437.3 | 1070.4/26.6 | 82.1/242.9 | 10.2/5.5 | 0 | 4444/4 |
| one | 2 | P | 1157.3 | 1445.7 | 1115.8/10.5 | 81.9/237.5 | 0.1/0.3 | 253 | 2384/6 |
| one | 2 | J | 1105.8 | 1516.2 | 1112.4/33.1 | 154.5/204.4 | 7.2/5.1 | 855 | 2326/6 |
| one | 4 | P | 1157.3 | 1505.1 | 1168.0/6.9 | 99.1/231.0 | 0.3/0.2 | 96 | 930/4 |
| one | 4 | J | 1105.8 | 1596.0 | 1199.2/67.4 | 123.4/194.5 | 9.6/2.2 | 8663 | 2176/8 |
| one | 8 | P | 1157.3 | 1631.0 | 1299.7/8.8 | 89.7/232.9 | 0.3/0.4 | 522 | 472/2 |
| one | 8 | J | 1105.8 | 1875.3 | 1408.3/94.0 | 157.1/204.5 | 8.7/3.3 | 10522 | 3935/2 |

Monotonic calls through libc (including vDSO) from the same intervals.
Remaining columns are syscall counts in a **separate** strace -f run,
first J/P pair between the two process clock calls. Thread CPU clocks
use the syscall path. Tracing stretches critical sections, particularly
affecting yield and futex counts. Do not apply their traced rates to CPU.

| Query | W | Engine | Mono | Thread CPU | Futex | Yield | pread64 | mmap | munmap | madvise | Other |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| half | 1 | P | 4790 | 0 | 487 | 829 | 735 | 0 | 0 | 0 | 18 |
| half | 1 | J | 10990 | 16144 | 3233 | 1286 | 737 | 3 | 1 | 0 | 52 |
| half | 2 | P | 4916 | 0 | 1213 | 925 | 736 | 0 | 0 | 0 | 24 |
| half | 2 | J | 9382 | 16144 | 3232 | 495 | 737 | 4 | 1 | 0 | 145 |
| half | 4 | P | 5098 | 0 | 1555 | 1099 | 736 | 0 | 0 | 0 | 38 |
| half | 4 | J | 8200 | 16146 | 3597 | 465 | 734 | 3 | 0 | 0 | 162 |
| half | 8 | P | 5530 | 0 | 1731 | 1199 | 736 | 0 | 0 | 0 | 82 |
| half | 8 | J | 7464 | 16144 | 3854 | 501 | 737 | 5 | 0 | 0 | 357 |
| like | 1 | P | 21132 | 0 | 9406 | 14300 | 3126 | 0 | 0 | 0 | 17 |
| like | 1 | J | 32763 | 67698 | 13766 | 11864 | 3024 | 3 | 0 | 0 | 107 |
| like | 2 | P | 20942 | 0 | 11551 | 12429 | 3126 | 0 | 0 | 0 | 20 |
| like | 2 | J | 26073 | 67752 | 13724 | 8261 | 3067 | 3 | 1 | 0 | 251 |
| like | 4 | P | 20974 | 0 | 12186 | 9280 | 3129 | 0 | 0 | 0 | 30 |
| like | 4 | J | 23360 | 67764 | 15167 | 4951 | 3066 | 3 | 1 | 0 | 345 |
| like | 8 | P | 21088 | 0 | 10659 | 5818 | 3131 | 0 | 0 | 0 | 63 |
| like | 8 | J | 20978 | 67776 | 13672 | 2651 | 3059 | 3 | 0 | 0 | 545 |
| one | 1 | P | 12114 | 0 | 5225 | 8257 | 1800 | 0 | 0 | 0 | 18 |
| one | 1 | J | 19614 | 14472 | 7397 | 6329 | 1800 | 3 | 0 | 0 | 70 |
| one | 2 | P | 11932 | 0 | 3460 | 4492 | 1800 | 0 | 0 | 0 | 18 |
| one | 2 | J | 15256 | 14472 | 4774 | 3039 | 1800 | 3 | 1 | 0 | 332 |
| one | 4 | P | 11477 | 0 | 1457 | 1510 | 1800 | 0 | 0 | 0 | 26 |
| one | 4 | J | 12430 | 14474 | 4994 | 1297 | 1800 | 5 | 2 | 0 | 1021 |
| one | 8 | P | 11980 | 0 | 3319 | 918 | 1800 | 0 | 0 | 0 | 28 |
| one | 8 | J | 10361 | 14472 | 5355 | 539 | 1800 | 5 | 3 | 0 | 1034 |

The half gap is already +37% at one threaded worker and +35% at eight.
At eight, scan user time contributes 95 of the 122 extra ms. LIKE loses
its resident advantage at one worker but the eight-worker diagnostic
does not reproduce the previous loss. Hits 1% goes from +3% at one to
+15% at eight, with 10,000 extra faults.

## What changed the prediction

The 50% comparison changed sign **before threading**. The original Ir
run used 49 groups with a threshold of 3 million. Rerunning that exact
binary on all 1,465 groups with the 90 million threshold saves the same
**five** page decompressions. Only the group containing the threshold
gets that benefit. The planner runs on every surviving group. Its excess
alone is 53.1M instructions on the full file against 1.9M saved in page
opening/decompression. The full serial difference is +56.2M. Native
replay takes 7% more CPU. Extrapolating a percentage from the prefix
treated a boundary saving as recurring work.

| 50% resident replay | P/J pages | P/J decompress M Ir | P/J planner M Ir | P/J total M Ir | Δ |
|---|---:|---:|---:|---:|---:|
| Prefix | 179/174 | 35.8/34.5 | 1.76/3.72 | 63.95/62.00 | −3.1% |
| SF30 | 5134/5129 | 906.6/904.7 | 42.80/95.88 | 1617.86/1674.04 | +3.5% |

Callgrind 3.22, same measure toggle and caller depth as single.md.
The full runs reported Valgrind brk growth limits and completed. The
decompress row includes decode_parsed_page. Inclusive totals overlap.
SF30 has 156,123/214,327 allocation calls. LIKE really did save CPU on
the full resident file. But Serial uses its own interpreter and slices
resident bytes. It cannot predict a turn on the concurrent engine.

## Isolations at eight workers

L50/LK/H1 are lineitem half, lineitem LIKE and hits one, in that order.
Each row compares J to P via three alternating pairs in the same quiet
session. The figures show the CPU premium in percentage points before
and after one change. Right column divides the reduction by the original
premium. Negative means it grew. These are sensitivity estimates. The
worker placement and adaptive schedule change even between adjacent runs.
Do not sum these fractions or credit changes smaller than five points.

| Change and prediction | L50 | LK | H1 | Apparent share removed (%) |
|---|---:|---:|---:|---:|
| Use monotonic recipe clock, expect savings proportional to calls | 28.4→22.4 | 9.4→10.8 | 11.7→15.2 | 21/−15/−30 |
| Drain on workers, expect fewer remote frees and wakes | 28.4→22.2 | 9.4→20.0 | 11.7→9.3 | 22/−113/21 |
| No helpers, expect fewer faults on hits | 28.4→40.9 | 9.4→12.8 | 11.7→9.5 | −44/−36/19 |
| No packet splitting, expect fewer landings but a slower reader | 28.4→29.5 | 9.4→5.3 | 11.7→18.0 | −4/44/−54 |
| Read on submitter, expect better locality | 28.4→30.3 | 9.4→11.0 | 11.7→13.3 | −7/−17/−14 |
| Disable planner counters, expect little | 26.5→27.9 | 12.6→14.6 | 13.5→10.6 | −5/−16/21 |
| Default glibc thresholds, expect little on warmed buffers | 27.9→31.2 | 14.6→11.7 | 10.6→15.4 | −12/20/−45 |
| Skip read-buffer zeroing, expect help on hits | 20.6→23.6 | 13.1→11.2 | 9.8→7.2 | −15/15/27 |
| One glibc arena, expect worse lock contention | 25.2→26.4 | 9.8→17.9 | 2.1→11.0 | −5/−83/−424 |

Rows 1–5 used one diagnostic binary and the original host as control.
Row 6 compares builds with and without the counters feature. Row 7
uses the latter. Row 8 uses bounded pread into spare capacity. Row 9
also uses worker drain, monotonic recipe time and no helpers on both
sides of the arena experiment. The tiny H1 denominator makes its
fraction unstable. One arena raises L50 P/J CPU from 369/478 to
535/688 ms. It serializes allocation and cannot measure the price of
one remote free. No allocator settings or device changes shipped.

### Calls, transfers and sleep

* The timed dev dependency selected planner counters even without
  join-counts. Both engines ran thread-local samples with a zero clock.
  Phase CPU profiling and core timeline were off. J additionally sampled
  CLOCK_THREAD_CPUTIME_ID twice per recipe for feedback, 22.0/46.3/16.1
  syscalls per visited group (734/1465/900 groups). P used elapsed
  time. Both now use the existing elapsed clock API. This includes
  descheduling in price samples. Queue and recipe feedback remain live.
* In a separate diagnostic, mean parks followed by an idle turn were
  51/49, 55/108 and 153/11 P/J out of 73/232, 84/483 and 234/36 parks.
  A permit can race with another consumer. This measures empty polls,
  not whether the kernel woke spuriously. The J caller returned to
  pending 243/535/253 times out of 498/1088/519 waits. Draining on
  workers removes all of those caller polls. In an independent role
  probe, caller CPU fell 12→1, 33→0, 12→1 ms and J voluntary switches
  fell 3893→3230, 13286→11902, 3718→3493. Worker processing remains.
* In the first traced eight-worker pair I mapped private futex wakes to
  addresses used for Rust park waits (expected word 4294967295). Caller
  wake attempts P/J were 4/304, 3/614 and 2/323. J fell to 3/3/3 with
  worker drains. Scan worker attempts P/J were 59/79, 59/127 and
  1534/26, of which 0/9, 7/26 and 442/1 found no waiter. The final
  J traces had 128, 263 and 818 worker attempts, with 32, 73 and 29
  finding no waiter. A wake can beat the wait syscall. These counts
  include worker reports and exclude locks on other addresses.
* Neither host explicitly spins before park. I expected lock spinning
  to matter on L50. With ITIMER_PROF at 1 ms over six scans per arm,
  P/J samples within 16 bytes of a PAUSE in the executable were 2/10,
  9/25, 2/6 out of 804/1104, 5012/5329, 4422/4678. This proxy accounts
  for about 3/5/2% of the excess samples. It misses shared libraries
  and includes adjacent instructions. The strace yields are especially
  misleading here. No evidence for a dominant spin loop.
* An allocation probe keyed each live allocation by address, size and
  allocating thread. Across two warm scans per side, frees on a different
  thread numbered 32,540/95,616, 180,648/401,354 and 57,834/97,008.
  Total cross-thread MB were 147/382, 161/1033 and 687/900. Moving J
  drains onto workers reduced these to 252, 967 and 861 MB. That removes
  55%, 8% and 18% of the byte excess. A worker taking a prefix need
  not have made each batch in it. Most remote frees remain inside the
  scan. Allocation probes perturb the schedule and count realloc as a
  release and new allocation. No allocator probe ran in the final pairs.
* J helpers took 35/97/111 packets per scan. Removing them in the role
  probe cut H1 worker system CPU from 117 to 49 ms, but reader system
  CPU rose from 205 to 240 ms. H1 minor faults went from 19,018 to
  15,874. A large queue can exhaust bins even with only dedicated readers.
  L50 and LK had almost no munmap or madvise. Neither trim nor host
  frees explain most of their user time.
* With equal hosts, median MB zeroed P/J from counting actual Vec growth
  were 0.002/0.024, 0.047/0.189 and 659/815. On hits I predicted more
  reuse would close the gap. Increasing each class allowance from 1 to
  32 MiB brought H1 zeroing down to 1/378 MB yet the CPU premium stayed
  at 8.9→8.5%. The limit would apply to every class of every reader.
  Kept the smaller pool. Cutting slots from 128 to 8 changed H1 CPU
  from 1616/1816 to 1866/1754 ms. Much of that apparent win is a slower
  control. L50 stayed +22%. Kept 128.

### What the concurrent driver actually executes

I also measured Ir in the **threaded** harness on SF30 half. One
worker, two dedicated readers per engine, final host, counters off.
Callgrind could not initialize rustix's vDSO clock under Valgrind. I
replaced just the outer process timer with zero in a temporary build,
leaving the monotonic scan clock running. A write probe zeroed counters
at the preceding result and dumped the next scan. Totals sum self Ir
across all threads. These are rounds P1 and J2 with JOIN_WARM=1.
Callgrind changes arrival order, so these counts describe this execution.

| One threaded worker | P | J |
|---|---:|---:|
| Ir, millions | 1618.08 | 1703.80 |
| Planner inclusive M, Explore::run or Lattice::next | 43.56 | 104.85 |
| Decompress M | 906.19 | 905.77 |
| Decode M | 196.40 | 196.58 |
| Check codes M | 346.68 | 346.68 |
| Compressed pages | 5134 | 5134 |
| Allocation calls | 154484 | 205331 |
| Allocator inclusive M | 41.71 | 75.46 |

**71% of the 85.72M extra instructions are in the planner.** Allocation
overlaps those calls. Of J's 104.85M, 101.15M are under 2,944 calls
to Lattice::advance. Direct children Facts::fields (733 calls, 36.29M)
and Facts::project (1,466 calls, 33.08M) together cost more than all
of P's Explore::run. Inside project, visiting the field costs 8.89M,
output_column 8.69M and release 6.58M. These inclusive counts locate
the cost of binding and revisiting fields across description waits.

Here both sides even opened the boundary pages.
Clock feedback and arrival order can change which offers win. This is
a different driver and different work from the five pages saved on
resident replay. That 71% is an instruction fraction, not a CPU fraction.

### Separate the file queue from the concurrent engine

Same worker drains, monotonic clocks, two readers and 128 slots.
In the resident arm both hosts lend slices from immutable file images
via their existing lookup APIs. Both use the concurrent scan, including
the directory for hits. The sole read instrumentation counts bytes zeroed
on buffer growth. Each row uses the same quiet session for both arms.
CPU ms P/J and median paired delta.

| Case | Workers | File queue | Δ | Resident | Δ |
|---|---:|---:|---:|---:|---:|
| L50 | 1 | 281/323 | +15.1% | 262/280 | +7.3% |
| L50 | 8 | 345/416 | +23.4% | 294/336 | +12.9% |
| LK | 1 | 1852/1799 | −2.8% | 2002/1617 | −19.0% |
| LK | 8 | 2098/2274 | +6.2% | 2245/1722 | −22.8% |
| H1 | 1 | 1348/1404 | +5.1% | 1078/1018 | −7.3% |
| H1 | 8 | 1880/1881 | +2.4% | 1180/1290 | +9.2% |

On L50 removing the file path removes about 45% of the eight-worker
premium. On LK it more than reverses the gap. On H1 the gap persists
without a device. Lending also changes readiness and therefore which
threads run the rest of the region. Synchronous pread on the submitter
still left the gaps in the isolation table. It can serialize the bank
and does not guarantee that the same worker decodes. The evidence
implicates suspension, resume and the ownership transfers around them.
It does not isolate cache misses from lock stalls. No hardware counters.

## What remains on the branch

Both sides use two dedicated readers, the same submit_shared split,
the same reuse bins and elapsed clock, and scan workers consume output.
A worker takes the joined drain notification after turn, drains the
available prefix, then forwards selected wakes before any park, including
at failure. A sequence lock preserves order for retained value checks
and the bound trace. No extra array clone in either discard sink.
This changes the comparison host only. Removing helper reads trades
away the extra I/O capacity measured in [idle](idle.md), potentially
important to wide scans. No production device changes or changes to
the scan gate, prices, ordered publication or page cuts.

Build the lattice example in scandal-next-vortex with Ohm
1.100.0-18, defaults disabled, LTO off and 16 codegen units. Enable
join-counts for counts and profile only. join-time checks the resolved
planner counters at runtime. The pool test retains then discards 64
ordered groups on one and eight workers. The Linux trace check below
passed all 18 scans. Every pread in a scan ran on at most two named
readers, no thread CPU syscalls, 3–5 caller futex waits for worker
reports. The final role probe saw under 1 ms of caller CPU in each case.
For a single case and width from a bench subdirectory, with the glibc
thresholds above and absolute file and executable paths, run

```sh
JOIN_WORKERS=8 JOIN_WARM=1 ../../quiet.sh timeout 104 strace -qq -f \
  -e trace=clock_gettime,pread64,futex,write,prctl -o like.after \
  "$binary" "$LP" join-time like
python3 "$join/check_host.py" like.after
```

Here join is the [example directory](../../../crates/scandal-next-vortex/examples/lattice/join).
The role probe and temporary experiments are in /mnt/nvme/sn/bench/parallel.

## Final pairs

34ebde1c. Counts first, ordered values or merged sums checked. Then
join-time on the same files and warm plans, one warm pair and three
recorded pairs J first, P first, J first. One quiet.sh session per width,
107 s caps, 16 hardware threads. L is SF30 lineitem and H all 100 hits
files. CPU and elapsed ms are medians. Δ is the median of **paired ratios**
minus one. The medians need not divide to that number. The three L50 CPU
pairs at eight were +17.2%, +0.3%, +14.5%. [Raw pairs and physical work](parallel-pairs.csv)
repeat each separate count result beside each round.

| Query | W | Rows or keys | Reads P/J | MB P/J | Codec P/J | CPU P/J | Δ | Wall P/J | Δ |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| L 50% | 8 | 89,987,369 | 736/737 | 16.87/16.72 | 734/734 | 437.6/439.6 | +14.5% | 56.4/60.8 | +24.3% |
| L 50% | 32 | 89,987,369 | 736/737 | 16.87/16.72 | 734/734 | 562.0/604.8 | +7.6% | 49.6/65.7 | +32.5% |
| L LIKE | 8 | 51,428,430 | 3153/3060 | 101.24/101.23 | 2930/2930 | 2258.6/2391.0 | +4.7% | 272.7/321.0 | +17.2% |
| L LIKE | 32 | 51,428,430 | 3334/3030 | 101.25/101.23 | 2930/2930 | 2921.2/2876.3 | -1.9% | 195.2/287.3 | +47.2% |
| L sum | 8 | 3 | 2930/3024 | 65.11/65.12 | 2930/2930 | 2961.2/3286.2 | +11.3% | 363.5/416.6 | +15.0% |
| L sum | 32 | 3 | 2930/3042 | 65.11/65.12 | 2930/2930 | 5025.7/5094.6 | +1.4% | 322.7/385.4 | +19.6% |
| H 1% | 8 | 1,005,457 | 1800/1800 | 879.09/879.09 | 1800/1800 | 1747.8/1895.1 | +11.9% | 178.0/230.4 | +32.1% |
| H 1% | 32 | 1,005,457 | 1800/1800 | 879.09/879.09 | 1800/1800 | 2456.6/2201.5 | -9.7% | 207.8/263.6 | +21.8% |
| H 50% | 8 | 49,964,611 | 1800/1800 | 879.09/879.09 | 1800/1800 | 1745.9/1888.4 | +8.2% | 183.2/231.2 | +28.6% |
| H 50% | 32 | 49,964,611 | 1800/1800 | 879.09/879.09 | 1800/1800 | 2380.2/2340.7 | -0.1% | 206.0/282.5 | +37.1% |
| H LIKE | 8 | 1,138,479 | 1799/1799 | 418.15/418.15 | 1799/1798 | 2979.9/3373.0 | +13.2% | 351.7/421.4 | +19.8% |
| H LIKE | 32 | 1,138,479 | 1799/1799 | 418.15/418.15 | 1799/1798 | 4172.9/4276.9 | +2.6% | 300.4/328.1 | +10.8% |

At eight only L LIKE met the CPU bar. At 32 only L50 exceeded +5%.
Every elapsed comparison was slower. On H1 at 32 the CPU win still
cost 22% elapsed. J occupied about 8.4 cores against P's 11.8.
The matched harness fixes asymmetry but does not establish an overall
speedup. The baseline and final sessions cannot be subtracted.

**For credit.** Measure full-file L50 first. In the one-worker threaded
run 50,847 extra allocations and 61.29M extra planner instructions coexist
with equal decoder work. Remote frees remain high on LK after moving the
drain. Count private bindings and ownership transfers across real waits
alongside lock traffic. A clock-only or allocator-only explanation fails.

**For units.** The five pages saved at the single threshold do not scale.
The threaded run can lose even those. Check page coverage under different
arrival orders. Prefix drains still free other workers' arrays. On LK at 32
the ordered scan took 47% longer on comparable CPU despite fewer reads.
Measure available turns behind the head separately from reader utilization.

## Checks

Ohm with defaults disabled. Core passed 126 including doctests, with two
measurement tests ignored. The planner library passed 516 with the existing
zero-column lookahead test ignored. Parquet differential passed 19 with
2,000 seeds each for single files and directories. The ignored exact_reads
also passed separately on the lineitem prefix with l_orderkey and 3,000,000.
Generated execution passed all 2,000 cases (6,250 executions, zero skipped).
The lattice example passed three tests in each of the default debug and
join-counts release builds. No hardware counters or system changes.

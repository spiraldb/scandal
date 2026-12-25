# D38 runs

Step 1 halved the frees across workers. On a quiet machine the [inline experiment](inline.md) found 3.45 / 1.93 / 0.20 glibc switches per batch with two workers and lent bytes (base / moved descriptions / packed). The remaining allocation in step 1 is the slot.

## Ownership for steps 2 and 3

- The task parks one waiter. Successful inputs count down together. Failure of a required input wakes it immediately, even if another token never returns.
- A queue entry borrows the run weakly. Issue upgrades all its runs before removing any. The flight owns the charges and writes immutable results there even if the batch has gone.
- Gather missing spans separately from input order. Opening slices by position. More keeps the preceding inputs, promotes likely matches and binds new spans in a new wave. Keep slot handles for values the result aliases.
- Cut before registration. A crossing leaf gets its own runs from the start. Later cuts through the remainder reuse that slot, even in flight. The physical read remains intact.
- Separate checkpoints so changes in registry work can be distinguished from changes in leaf storage.

## Step 2

Replaced registry members, two sorts, promotion by bounded proximity search and delivery into per-page slots. One immutable result and reservation per run. The queue indexes the run directly and coalesces across owners. A column losing part of a queued run withdraws that extent and binds the survivors again. This step still uses slots for private leaves. The next step removes those and their per-leaf run references.

Before the fixes, dropping one of two required reads returned Idle, including with the failure inside a cell. The concurrent issue and withdrawal model returned a 16-byte flight with zero required and reserved bytes. During development the tail-pruning test read 256 bytes instead of 64. Loom also caught double waking before park and observation of a failed cell run before publication of the failed attempt. Count parking and failure in the same atomic as remaining events. Publish a cell's receipt under its monitor.

## Step 3

A column owns private pages, input positions and opened values inline. Shared external cells are indexed by identity in the column. An opened value that still refers to a cell input keeps its slot. A declaring node holds the identity and successful value without keeping a request alive. A slot can have only one opener. The worker opens outside its lock. Removing the separate claim queue lets both kinds of owner use the same sweep. Each urgency visits each selected run once, even with many inputs in it.

Removed `Member`, `Wave`, `Tally`, the bounded promotion search, private slot phases, flight slot lists and the third queue index. The core count uses `wc -l` on Rust sources under `crates/scandal-next/src`, including the new `resolve/column.rs` and excluding `src/tests/`.

| | Base | Step 1 | Step 2 | Step 3 |
|---|---:|---:|---:|---:|
| Core | 6,478 | 6,480 | 6,521 | 6,465 |
| Tests under src | 2,492 | 2,611 | 2,673 | 2,781 |

### Failures reproduced before fixing

- A late subscriber to a failed crossing page parked on a second input. Registration now signals an already observed required failure too.
- Holding a cell still issued a read after dropping the task. Looking up the weight of a pending dictionary panicked at `resolved slot`. Holds now retain completed values and lookup checks publication.
- The first cut implementation lost the optional dictionary read of a lent page before use. A three-cell cycle left 100 bytes pending and reserved. Pin the cut's cell inputs and reject the edge that closes a cycle.
- A narrowed column issued an extra eight-byte dictionary. Release unused cell slots when pruning. `More` probed a lent likely span twice and read 72 bytes instead of eight. Match likely inputs by span or cell identity.
- Grouping object `u32::MAX` overflowed. Range over ordered keys and stop at another object.
- Both oracles reported excess peak memory on seeds 1077, 1900, 2204, 3679, 4039, 4600 and 4895 after removing deferred accounting. A focused test measured 256 bytes for a 128-byte crossing page. Release the slot's inputs before charging its opened value, as the column does. Any flight still has its own reference.

### Wakeup choice

A temporary four-column test completed four independent reads, draining the worker between arrivals. Signalling the first event every time gave three extra `Continue` steps before the last arrival. Counting down successes gave zero. Keep the latter with immediate failure. This compared the two policies on the private-leaf draft, using the step 2 waiter.

## Step 1

Base `913a57ac`. The cursor consumes a completed page visit. It unwraps a unique plan and clones only the leaf description of a shared one. The column root still anchors cursor splits. A batch column owns the description through its existing slot, which keeps the values declared above the leaf alive.

- Removed the page plan as the owner of a batch input, repeated shape checks during opening and the possibility of constructing a leaf slot with a non-leaf plan.
- Added no type, state, flag or scheduling rule. The move or clone happens once at the end of the visit.

## Allocator gate

The [inline experiment](inline.md) used 16 Mi rows, four columns and 65,536 leaves per scan. Here the groups have 128K rows and the pages 1K. Two workers either borrow all bytes or complete reads immediately. In a separate run without allocation tracing, I bracketed calls to `System.dealloc` of the slot allocation size during batch execution with `getrusage(RUSAGE_THREAD)`. This counts voluntary switches during those calls. The size includes the Arc header and went from 312 to 424 bytes. There were exactly 65,536 such calls per scan.

| Tree | Host | Scans per allocator | glibc switches during frees | mimalloc switches during frees |
|---|---|---:|---:|---:|
| Base | Lends | 4 | 20 | 0 |
| Base | Reads | 4 | 21 | 0 |
| Step 1 | Lends | 16 | 135 | 0 |
| Step 1 | Reads | 16 | 180 | 0 |

The probe changes how the workers overlap. As a cross-check, without that probe the median switches per batch over three scans after warmup were as follows. These include **all** waits. The size of the effect on a quiet machine cannot be inferred from this host.

| Host | Base glibc | Step 1 glibc | Base mimalloc | Step 1 mimalloc |
|---|---:|---:|---:|---:|
| Lends | 0.0762 | 0.0371 | 0.0039 | 0.0059 |
| Reads | 0.0214 | 0.2456 | 0.0010 | 0.0039 |

## Step 1 ownership and registry work

Medians of three traces. Each pair is base / step 1. Allocations count successful exploration allocations, including reallocation and publication. Remote frees count those freed by another worker during batch execution. Both are per input leaf. Worker overlap affects the remote fraction. Including local frees, the count per leaf on two workers went from 2.04 to 1.04 lent and 2.08 to 1.08 with reads for both group sizes. The allocation still happens on the explorer.

| Group | Host | Workers | Allocations per leaf | Remote frees per leaf | Registered members per run |
|---|---|---:|---:|---:|---:|
| 128K | Lends | 1 | 2.307 / 2.307 | 0 / 0 | — |
| 128K | Lends | 2 | 2.307 / 2.307 | 0.195 / 0.108 | — |
| 128K | Lends | 8 | 2.309 / 2.309 | 0.379 / 0.226 | — |
| 128K | Reads | 1 | 2.816 / 2.793 | 0 / 0 | 16.02 / 17.21 |
| 128K | Reads | 2 | 2.965 / 2.965 | 0.090 / 0.033 | 15.98 / 15.98 |
| 128K | Reads | 8 | 2.998 / 2.998 | 0.386 / 0.144 | 15.97 / 15.97 |
| 1K | Lends | 1, 2, 8 | 11.977 / 11.977 | 0 / 0 | — |
| 1K | Reads | 1 | 12.469 / 12.469 | 0 / 0 | 15.97 / 15.97 |
| 1K | Reads | 2 | 12.470 / 12.470 | 0.059 / 0.040 | 15.94 / 15.94 |
| 1K | Reads | 8 | 12.475 / 12.475 | 0.443 / 0.204 | 15.75 / 15.75 |

The registry still handles each member at registration, issue and delivery. In the two-worker 128K reads case both trees registered 65,536 members in 4,100 runs. Register / issue / completion lock acquisitions per run were 0.250 / 0.252 / 0.999 before and 0.250 / 0.251 / 1.000 after. The median physical read count in that concurrent trace was 4,096 / 4,100, with 268,435,456 bytes each. Coalescing varies with worker overlap. Lending registered nothing.

## Steps 2 and 3 per leaf

Same traces. Pairs are step 2 / step 3. The last column counts registry entries per input leaf. The run count at delivery matched registration in every trace. The earlier registry handled one member per input leaf in the two-worker 128K read case. Lending did neither. Counts include changes of priority if any.

| Group | Host | Workers | Exploration allocations | Remote batch frees | Registry entries |
|---|---|---:|---:|---:|---:|
| 128K | Lends | 1 | 2.3067 / 1.2540 | 0 | 0 |
| 128K | Lends | 2 | 2.3070 / 1.2544 | 0.1177 / 0.0019 | 0 |
| 128K | Lends | 8 | 2.3088 / 1.2560 | 0.2177 / 0.0085 | 0 |
| 128K | Reads | 1 | 2.5190 / 1.7068 | 0 | 0.0364 / 0.0625 |
| 128K | Reads | 2 | 2.8871 / 1.8559 | 0.0391 / 0.0061 | 0.0626 / 0.0626 |
| 128K | Reads | 8 | 2.9196 / 1.8881 | 0.1586 / 0.0339 | 0.0627 / 0.0627 |
| 1K | Lends | 1, 2, 8 | 11.9768 / 10.9221 | 0 | 0 |
| 1K | Reads | 1 | 12.3912 / 11.3600 | 0 | 0.0626 / 0.0626 |
| 1K | Reads | 2 | 12.3918 / 11.3606 | 0.0416 / 0.0079 | 0.0627 / 0.0627 |
| 1K | Reads | 8 | 12.3971 / 11.3667 | 0.1941 / 0.0265 | 0.0635 / 0.0635 |

For two workers and 128K groups, both steps registered and delivered 4,104 runs for 65,536 leaves with reads. Median physical reads were 4,100 / 4,096, both at 268,435,456 bytes. Registration, issue and completion lock acquisitions per run were 0.250 / 0.251 / 0.999 in step 2 and 0.250 / 0.250 / 0.998 in step 3. Local plus remote batch frees per leaf fell from 1.039 to 0.040 lent, and 1.141 to 0.204 with reads. The scaling host uses measured link feedback. The one-worker traces varied in batch size, with 2,388 / 4,096 median registered runs.

## Physical study

Base and step 1 matched individually on reads and bytes, keyed by seed, workload, profile, window and estimate. The table uses seeds 1–12 with `STUDY_PHYSICAL=1 STUDY_ADAPTIVE=1` and includes the 64 KB fixed comparison. No held-out seeds or full fixed-window sweep.

| Study | Cases | Reads | Bytes |
|---|---:|---:|---:|
| Changing link | 900 | 843,281 | 146,795,387,994 |
| Lookahead | 720 | 847,771 | 115,549,228,290 |
| Lookup | 144 | 336 | 66,386,880 |
| Refined | 144 | 23,159 | 15,343,140,742 |
| Wide filter | 72 | 63,272 | 13,426,852,752 |
| Total | 1,980 | 1,777,819 | 291,180,996,658 |

Steps 2 and 3 matched one another in all 1,980 cases. Each used **1,777,786 reads and 291,176,786,824 bytes**, down 33 reads and 4,209,834 bytes from base. 1,955 cases were unchanged. No case read more bytes. All changes were adaptive.

- Full scans saved 22 reads net across 16 changes. Three cost more at identical bytes. Seed 4 object ×10 with estimate (1,1) added four, seed 7 object ×10 without an estimate added five, and seed 5 NVMe ×10 without one added one. Many small files saved 11 reads at seed 4 object ×10 with estimate (1,1).
- The old registration joined across owners and assigned the earliest urgency to the whole extent. Now dispatch starts with the most urgent run and joins available neighbours there. Owner boundaries and promotion change which runs can travel together as the adaptive window moves. Full scans and many small files moved the same bytes in different groupings.
- Eight selective-filter cases at seed 5 saved bytes at equal read counts. Seven saved 591,918 bytes each and one saved 66,408. Optional coverage can now be withdrawn independently, including a pruned tail. The study measures total bytes and cannot separate speculation from gap bridging.

## Verification of steps 2 and 3

- `target/step2.patch` applies to `9d25cb33` and excludes instrumentation. Each checkpoint used Ohm offline, six jobs and the test profile overrides below. `target/all.sh` drives the checks and `target/trace.sh` adds counters temporarily. `target/step2.*` and `target/step3.*` hold the logs.
- `SIM_CASES=5000 cargo +ohm test -p scandal-next --no-fail-fast` exercises the simulator, threaded oracle and naive reader on seeds 0–4,999. Step 2 passed 116 tests including the rerun. The threaded oracle reported idle timeouts on seeds 921, 922 and 927 across a logged freeze. Its full rerun passed all 5,000. It reported no duplicate bytes and repeated metadata parsing in 605 cases. The oracle checks successful leaf opens separately.
- Step 3 passed 123 tests counting replays (108 library, 5 address, 1 scaling, 9 simulator). The seven peak cases passed on both hosts in isolation and in the full runs after the fix. The naive reader passed 5,000. The simulator timed out on seed 4524 during a freeze and passed all 5,000 on rerun.
- The threaded oracle passed all 5,000 seeds across two runs and replays. The first run hit idle timeouts on 4453, 4467, 4469, 4471 and 4474. The rerun passed those and timed out on 946. Both overlapped logged freezes. Each of the six passed separately. Each full threaded invocation had at least one timeout.
- Seed 4524 passed on threads in both full runs. Extra isolated threaded replays timed out under load, including two during freezes. It passed with CPU affinity limited to two CPUs, all five workers and the original timeout.
- The simulator reported no discrepancies in comparable waste counters. It reported repeated bytes in 2,052 cases and repeated metadata parsing in 423. These counters include shared layouts. The successful-open check accounts for a plan used in two places. No leaf exceeded its allowed opens.
- Both passed the 12 target-scoped Loom models and the CI log check, with 31,163 / 23,041 interleavings. Two early models explored one schedule. Racing a second issuer on withdrawal and observing the queue before dropping the last consumer made both branch. The pre-existing unused array warning remains.
- The five physical studies passed separately at each checkpoint. No release timing, reader benchmarks or old-engine runs. The quiet-host switches above are from the supplied experiment. The new measurements count operations.

## Step 1 verification

Before the change, `parked_leaves_release_their_page_plans` failed because a weak reference to a page plan still upgraded while the batch waited. All six tests in `tests/runs.rs` pass after the change. They cover plan lifetime, extra bytes requested by open with lending and a one-byte budget, refinement between pages, queued withdrawal on tighter evidence, cancellation during a read and cutting the rest of a column with an outstanding read. The withdrawal test issues before draining because issue can retire the entire queue after an idle step.

I used Ohm offline with six build jobs. The shared release build queue was occupied. The paired study and scaling builds used the test profile with `profile.test.package.scandal-next.opt-level=2` and `profile.test.package.scandal-next.debug=0`, with debug assertions enabled. The temporary harness used the counters from `ngates/sn-inline` at `9434a90a`, with counts for exploration allocations, runs and members, and a separate slot-free probe. I discarded an early trace that changed allocator layout at run time and aborted on teardown. The reported traces use the experiment's compile-time `INLINE_TRACE=1`. Both allocators ran the same untraced executable with the inline experiment's glibc thresholds. No wall-time comparisons.

- `SIM_CASES=5000 cargo +ohm test -p scandal-next --no-fail-fast` with the same test profile overrides passed 114 tests (99 library, 5 address, 1 scaling, 9 simulator). Simulator and threaded oracles and the naive reader each passed seeds 0–4,999. Eight tests were ignored by default, including the unchanged D23 requirement. The five physical studies ran separately. The six focused tests also passed with the default test profile after strengthening the byte and cut assertions.
- Target-scoped `--cfg loom` with `cargo +ohm test -p scandal-next --features loom --lib loom_` passed all 11 models, 21,701 interleavings in total. The CI log check passed. The pre-existing unused array result warning in the concurrent completion model remains.
- No reader benchmarks, old-engine tests or workspace build. The local `target/step1.patch` excludes instrumentation. The separate `target/measure.patch` contains the temporary Linux counters for reproduction with `target/bench.sh` and `target/watch.sh`.

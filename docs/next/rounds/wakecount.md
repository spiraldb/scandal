# Keep D34 and wake everyone

Counted wakes helped large pools waiting for reads, but failed the CPU and physical work checks. Across 144 real scans per version, empty steps fell 61% (353,615 to 136,520). With 32 workers and delayed reads, counted wakes used less CPU in all nine pairs for both layouts. With 16 workers, immediate reads and 128K groups, they used more CPU in seven of nine pairs. The median paired increase was 2.3%. Small differences on this shared machine are uncertain.

There is also a deterministic reason to reject the change. The existing ordered-limit directory test with a rare filter, eight workers and adaptive lookahead on the object profile read **121 footers** against a bound of 111. Broadcast read 74. The candidate made 236 reads for 9,870,242 bytes against 158 for 7,004,100. Both returned the first ten rows. Changing who runs next changes exploration and the simulator's jitter sequence. This test does not isolate which caused the extra reads.

I removed the production change, host changes and diagnostic counters. The measurement cases and a Loom model remain. Base revision 6ec9f704.

## Would fewer notifications suffice?

D34 already checks for work in `Shared::unlock`. It looks for ready tasks, head output, memory grants, exploration, drops or termination. A completion that wakes no waiter can also settle early when the lock is busy and another read remains. Registration signals only when it queues new runs.

I counted events before testing the hint. In one broadcast sweep over the 16 real cases, 15,941 unlocks or early settlements skipped the callback. Of 85,932 callbacks, only two registrations found the read queue already drained. Another 25,318 were completions that left an already nonempty ready set unchanged. That last count is an upper bound on redundant callbacks **in this category**. A completion can also make exploration affordable. Checking admission again can itself trim the registry. These counters cannot tell whether another worker has already committed to taking the work.

In the 32-worker delayed 8K case, just 503 of 5,037 callbacks were in that unchanged-ready category and zero registrations found an empty queue. There were 14,131 empty steps. Skipping stale registrations alone would save none there. The slow simulator still wakes a crowd when a single device slot reopens, even without an engine notification. I did not suppress callbacks on a guess that a previous wake will suffice.

## Host contract tested

The engine kept the existing test for news. It passed the ready set size, with a minimum of one for head work, a memory grant or room to explore. A split can then announce more parallel work. Registration signalled one issuer because a worker takes a vector of reads under one lock. This is a conservative hint, potentially stale by delivery. End and failure passed `usize::MAX` and always woke everyone.

A host may use the count only if it guarantees progress from a selected worker. The worker must eventually run, keep stepping through output and continuations until idle or terminal, and be able to issue reads. The host must settle issued reads and signal when capacity reopens. Before a selected worker retires or stops being polled it must transfer that obligation to another eligible worker. The threaded oracle signalled a replacement before voluntary retirement. If the only selected worker never returns after the last completion, all other workers can sleep forever with a runnable task. DataFusion partitions cannot promise another poll, so their host kept broadcasting. No engine state tracks the choice.

The host snapshots a mutex-protected generation before stepping. After publication it increments the generation and signals up to the hint with `notify_one`. A worker that sees Idle rechecks under the same mutex, then releases it atomically with parking. Thus a racing publication is visible either to the step or to the generation check, or can signal a parked worker. Two notifications can merge because the recipient drains work. The new Loom model checks this argument with two publishers and one worker at preemption bound three. It assumes the worker returns. It does not prove fairness or arbitrary host implementations.

## Real threads

Broadcast → counted, independent medians of nine runs after one warmup per binary, alternating which binary ran first. The 16 Mi rows have four columns. The 128K groups have 16K pages and the 8K groups have 8K pages. A worker issues up to 16 reads per step. At delay zero the caller completes them immediately. Otherwise 16 reader threads sleep 1 ms per read. Every scan checked its output row count.

CPU is summed Linux schedstat time in ms. Voluntary context switches and CPU include readers. Wakes count actual returns from condition waits. An Idle step can retry without sleeping, and a wait can return more than once. Adaptive grouping varies the read count, so CPU differences include changes to physical work.

| Group | Delay ms | Workers | Empty | Wakes | Switches | CPU ms | Reads |
|---|---:|---:|---:|---:|---:|---:|---:|
| 128K | 0 | 2 | 1→1 | 1→1 | 2→1 | 211.46→209.86 | 3424→3380 |
| 128K | 0 | 8 | 12→13 | 11→11 | 22→20 | 139.11→137.13 | 3232→3212 |
| 128K | 0 | 16 | 48→27 | 44→22 | 54→36 | 145.37→153.04 | 3048→3056 |
| 128K | 0 | 32 | 128→54 | 121→44 | 171→79 | 176.68→174.05 | 3016→2192 |
| 128K | 1 | 2 | 130→87 | 127→87 | 1812→1323 | 159.97→155.97 | 1616→1216 |
| 128K | 1 | 8 | 769→706 | 760→675 | 2932→2677 | 207.36→209.29 | 2012→2032 |
| 128K | 1 | 16 | 2424→1464 | 2400→1383 | 5045→3421 | 275.25→240.94 | 2016→2008 |
| 128K | 1 | 32 | 8171→2289 | 8132→2156 | 12907→4278 | 380.75→312.46 | 2816→2140 |
| 8K | 0 | 2 | 1→1 | 1→1 | 1→1 | 150.70→153.21 | 4096→3416 |
| 8K | 0 | 8 | 13→10 | 12→9 | 18→13 | 170.42→157.17 | 4112→4108 |
| 8K | 0 | 16 | 40→25 | 36→23 | 59→29 | 172.34→172.32 | 4116→4132 |
| 8K | 0 | 32 | 139→74 | 132→64 | 218→71 | 197.06→188.64 | 4128→4168 |
| 8K | 1 | 2 | 140→125 | 139→122 | 2503→2464 | 210.82→206.91 | 2276→2308 |
| 8K | 1 | 8 | 2923→1445 | 2920→1408 | 8084→5683 | 312.31→281.64 | 4204→4176 |
| 8K | 1 | 16 | 7209→3376 | 7218→3191 | 12866→7796 | 388.26→341.12 | 4308→4132 |
| 8K | 1 | 32 | 16130→4866 | 16226→4546 | 23398→9115 | 514.80→388.56 | 4252→4500 |

## Simulator

Same direction, medians over full-scan seeds 1–5, no jitter, matching adaptive link estimate. Every scan read 439,091,200 bytes. The zero-latency profile has 1,024 slots, the 1 ms profile has 16 and the slow profile has 64, 30 ms latency and 50 MB/s. The counted host merged hints within one event by maximum and woke at least one worker when device capacity reopened. Broadcast woke all on either event. The comparison includes this host choice.

Switches count changes in worker ID between successive simulated steps. There is no OS scheduler in the model. CPU includes format costs and 1 µs per non-read step. It charges nothing for signalling. At 1 ms no pool halved empty steps. Two workers went from 220,134,800 to 220,137,800 simulated CPU ns. On the slow link 32 workers cut empty steps by 84% and CPU by 5.8%.

| Link | Workers | Empty | Wakes | Virtual switches | CPU ms | Reads |
|---|---:|---:|---:|---:|---:|---:|
| resident | 2 | 0→0 | 0→0 | 517→517 | 220.88→220.88 | 3072→3072 |
| resident | 8 | 0→0 | 0→0 | 707→707 | 220.90→220.90 | 3072→3072 |
| resident | 16 | 0→0 | 0→0 | 954→954 | 220.91→220.91 | 3072→3072 |
| resident | 32 | 0→0 | 0→0 | 1139→1139 | 220.95→220.95 | 3072→3072 |
| 1ms | 2 | 8→11 | 8→11 | 140→155 | 220.13→220.14 | 810→808 |
| 1ms | 8 | 46→32 | 46→32 | 256→244 | 220.19→220.18 | 390→389 |
| 1ms | 16 | 94→60 | 94→60 | 398→360 | 220.27→220.24 | 200→203 |
| 1ms | 32 | 192→111 | 192→111 | 588→488 | 220.42→220.34 | 104→120 |
| slow | 2 | 518→514 | 518→514 | 652→985 | 220.89→220.88 | 1542→1542 |
| slow | 8 | 4128→1540 | 4128→1540 | 5371→2574 | 225.02→222.43 | 3072→3072 |
| slow | 16 | 8224→2467 | 8224→2467 | 10489→4409 | 230.02→224.26 | 3072→3072 |
| slow | 32 | 16512→2586 | 16512→2586 | 18956→4622 | 238.40→224.47 | 3072→3072 |

## Checks and reproduction

- Built locally with Ohm, four Cargo jobs, offline, release with LTO off and 16 codegen units. Both benchmark binaries included the same diagnostic counters. Set `MALLOC_MMAP_THRESHOLD_=1000000000` and `MALLOC_TRIM_THRESHOLD_=100000000000`. The retained ignored tests are `what_notifications_cost` in scaling and `study::wake_cost` in sim. Run with `--ignored --exact <name> --nocapture`. The retained code measures broadcast.
- Counted build, seeds 0–9,999 with `SIM_CASES=10000` and exact test names. `oracle::oracle_on_threads` passed 10,000 with 818,249 idle steps. `oracle::oracle` passed 10,000 with 996,946 idle steps on a full rerun after 15 timeouts during the recorded machine freeze. No oracle failure remained. These are separate workloads from the tables.
- Counted release test binaries passed 74 library tests, five address tests and eight ordinary simulator tests. Only the directory test above failed. I reran it on broadcast without changing the bound. The existing D23 test was already ignored and remains so. I did not build DataFusion or the comparison crate.
- Counted Loom passed all 11 models with the CI target-scoped `--cfg loom`, feature loom, profile ci and `scripts/check-loom-log.sh` for `tests::models`.
- After restoring D34, the release crate suite passed all 88 active tests. Both ignored wake measurements passed when run explicitly. All 11 Loom models and the CI log check passed again.

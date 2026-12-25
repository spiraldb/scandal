# One price fails the 5% test

**Keep the option to refine after filtering. Test one running mean before building a wait predictor.**
The simplest rule within 2% of the fastest average time used page coverage, a single-request rate and free permits.
It lost by over 5% to the faster of early and late in **20.65%** of held-out pairs.
The modeled price lost in **26.18%**. Both can waste most of the first wave. Set a byte budget before deployment.

```text
B = single_request_rate * base_latency / 2
u = (0.5 + sum(fraction_of_pages_touched)) / (1 + settled_groups)
with_dictionary = filter_body_bytes < B
on_filter_start(x) = advance_whole_if(u*B > (1-u)*x)
on_nonempty_mask(x) = refine_deferred_if(untouched_bytes(x) > index_bytes(x) + B)
```

Always fetch the dictionary. If the body waits, start it only on an inconclusive dictionary.
Advance in column order only through an adjacent join or a free permit, within memory.
An empty group contributes zero, including a dictionary rejection. Update from actual masks even on coarse reads.
Use per-scan history here because both fields have identical cuts. Different cuts need separate estimates.
This is `singlehalf` in [policy.rs](policy.rs). No early index, CPU cover estimate or decay.

## Held-out results

Each triple is median / nearest-rank p95 / maximum of paired ratios to the survivor oracle.
GM is the geometric mean of the ratios. Loss counts drained times above 1.05 × min(early, late).
Smaller is better. [Full results](results.txt) break out devices, scans, selectivities, layouts and probes.

|Rule|Elapsed ×|Bytes ×|GM time / bytes|Loss|
|---|---:|---:|---:|---:|
|Oracle|1 / 1 / 1|1 / 1 / 1|1 / 1|—|
|Always early|1.000 / 7.121 / 77.95|1 / 944.86 / 2129|1.422 / 3.785|29.19%|
|Always late|1.279 / 3.761 / 22.64|1 / 1 / 19.78|1.502 / 0.851|52.77%|
|Today, modeled|1.139 / 1.963 / 17.68|1 / 29.08 / 1451|1.255 / 1.798|54.17%|
|Price|1.027 / 1.688 / 16.66|1.0001 / 34.83 / 2129|1.133 / 1.658|26.18%|
|Idle and below one trip|1.074 / 2.904 / 21.71|1 / 28.58 / 2129|1.292 / 1.583|37.32%|
|Two means, joint outputs|1.001 / 1.650 / 16.66|1 / 57.81 / 2129|1.100 / 1.943|15.91%|
|**One mean**|**1.017 / 1.606 / 16.66**|**1 / 57.54 / 2129**|**1.117 / 1.790**|**20.65%**|
|Two means, half trip|1.030 / 1.566 / 16.66|1 / 6.85 / 2129|1.119 / 1.427|27.03%|

[Protocol](study.md) fixed equal weights and GM elapsed as primary. Even seeds 0–62 selected among 37 settings.
Two means won development. It learns dictionary survival separately, prices the sum of output sizes and uses a full trip.
One mean was 1.48% slower there and 1.50% slower here, with 7.9% lower GM bytes here.
Including five extra sensitivity checks, one mean was 1.89% behind the fastest (same rule, .75 prior). We kept the original choice.
No history-free rule qualified. This 2% result is aggregate. No candidate comes close on every workload.
If byte amplification matters, halving the joint rule's trip cut byte p95 sharply at 1.74% time cost versus joint.

## How the test works

32 odd seeds × 1,120 cells = 35,840 cases per rule. Same file and latency draws by GET ordinal within a pair.
Seeds repeat across cells. Time includes every issued read through drain, even if canceled.
Shared scans start together, admit groups round-robin and report device makespan and total bytes.
Transfers share aggregate bandwidth equally after latency, up to each request cap. Rates below are decimal MB/s.
NVMe 100 µs, 4000 total / 3000 per request, 16 slots. Store 30 ms, 2000/90, 128. Slow 10 ms, 20/20, 8. Serial uses store with one slot.
Latency multipliers 1, 5, 500/30 with probabilities .989, .010, .001 extend `rounds/objstore.md:11–24` to all links.
Four virtual workers decode 300 MB/s each. Decode the filter unless disproved, then one job per nonempty group for touched pages.
Small 2 groups, large 64, shared 3 × 32, LIMIT 100 on 64, tight memory on 64. Normally 128 MiB, tight fits two groups.
Reserve a whole group's possible reads plus 16 decoded bytes/row until completion. LIMIT counts a finished prefix,
admits to 1.25× remaining estimated demand and drops unissued work on satisfaction. No footer, cache or scheduler CPU.
Each group has 32,000 rows, 32 equal pages per output, known row cuts and 1 KiB offset indexes needed to name runs.
Dictionary/body/output sizes are 72/304/91136/61792 or 5461/184770/647136/1677312 B.
Layouts put columns side by side or far apart. Touching columns join within a wave. Consecutive selected pages join. No paid gap bridging.
Selectivity 0, .001, .01, .1, .5, .9, 1. Sample distinct rows per group or one circular file interval at equal count.
A dictionary proves 75% of empty groups in expectation. Everything else needs filter decoding.
Early registers all coarse inputs immediately. Late waits at both guards and indexes when saved bytes exceed index size.
The oracle knows proofs, masks and LIMIT cutoff, still verifies filters, pays index dependencies and can request selected
pages before filter completion. Take the fastest drained survivor schedule among whole, byte-saving refinement and
refinement saving over one trip, breaking ties on bytes. This hindsight benchmark can lose to another schedule.
Its bytes belong to the fastest schedule, explaining ratios below one.

Today uses `useful × trip >= (1-useful) × bytes` for remaining columns together when pending work leaves room.
Trip is latency × min(aggregate rate, consumption). Target is two trips plus a worker allowance, capped by memory.
Initial usefulness of 0.5, cold dictionary probe, head surcharge, futile backoff and pre-mask coarse choice are modeled.
Common admission, fixed worker allowance and group cuts approximate the engine at `8a1d5040`.
See `crates/scandal-next/src/{policy.rs:25–48,63–66,88–96,batch.rs:86–109,ledger.rs:234–239,scan.rs:600–601}`.

Price models `reviews/codex-late.md:40–57` per group. Buy the body if p × rate × exposed trip exceeds unused bytes.
With the body, enumerate both outputs jointly across whole now, index now and either path after filtering. Reprice at mask.
Minimize expected physical bytes + hit probability × single rate × positive time beyond both guard and independent CPU cover.
Use the slower leaf once. Predict each dependency by base latency plus transfer, cover by ready and running CPU work / four.
Learn body demand, conditional nonempty frequency and conditional page coverage with .75/.5/.5 priors of weight one,
discounting history by .875 per observation. No future outcomes enter policy. It cannot predict tails, other groups'
slot demand, actual joined transfer duration or fragmented page waves. Device rates and base latency are supplied as accurate host estimates.

## What breaks

The slot, one-group startup, clustering and drift probes are outside the matrix. Times and bytes are medians unless seeded.
- **Where.** Median paired loss exceeded 5% in 312/1,120 cells for price, 238 for one mean. Individual loss rates
  (price / one mean) were NVMe 20/15%, store 33/33%, slow 41/25%, serial 10/10%, shared 26/22%, tight 5/2%.
  With LIMIT on the slow link, 70/28%. For two wide empty groups there without LIMIT, price took 29.13 ms, 2.76× min at median.
- **Startup.** One passing narrow scattered store group without tails took 31.52 ms for both, 61.52 today and 91.53 late,
  all 153,304 B. Two empty narrow NVMe groups (seed 1) bought 306,608 B versus 144 B, 176.65 versus 100.04 µs.
- **Slots.** With 48 rejecting scattered narrow groups and no tails, 32 groups × four GETs filled all 128 slots.
  Price and one mean issued 4.91 MB and took 60.01 ms versus late's 3,456 B and 30.00 ms. Holding 25% of slots
  back from speculative outputs still took 60.01 ms. Holding 50% took 31.32 ms. One free permit proves little.
- **Tail.** Store seed 19, 64 empty scattered narrow groups. Price issued 221 GETs, one mean 191, late 75.
  Both reached a 500 ms draw versus 60 ms late and 30 ms oracle. The 16.66× worst time includes draining.
- **Clustering.** At .001 on 64 wide scattered store groups without tails, price took 95 ms / 12.52 MB clustered
  versus 302 ms / 124.17 MB spread (951 GETs). Early took 161 ms spread. Physical coverage alone misses run count.
- **Oscillation.** Count changes of the two pre-mask actions between successive body starts. Tight slow, wide adjacent,
  .001 spread gave price median 30 changes and 19 immediate reversals in 64 groups. It still beat min by 6.6%.
  The largest cell median for one mean was five reversals. These include permit effects, with no reissue of a committed leaf.
- **Drift.** Four-group memory, wide scattered store, 32 full then 32 empty. Median second-half bytes were 73.76 MB
  for one mean, 24.73 price, 15.44 with .5 decay and 1.47 late. Empty then full took 1064 ms one mean versus 880 price.
- **Sensitivity.** GM time/bytes for one mean at .25/.75 prior were 1.118/1.43 and 1.096/1.89. Prior weight .25/4
  gave 1.116/1.73 and 1.120/1.90. Quarter/full trip gave 1.133/1.51 and 1.123/2.11.
  For price, scaling rate .5/2 gave 1.136/1.40 and 1.132/1.96. Hit and coverage priors .01/.99 gave 1.186/1.20
  and 1.141/2.19. Body prior .05/.99 gave 1.192/1.26 and 1.128/1.70. Weight .25/4 gave 1.130/1.59 and 1.141/1.75.
  Decay .5/1 gave 1.137/1.73 and 1.132/1.63. Zero/double cover gave 1.133/1.67 and 1.136/1.65.

## What to measure before building
The serial dictionary calculation works. The local estimate treats today's spare slots as free of future demand.
Charging a shared wait once within a group did not fix that. Independent leaf prices ran slightly faster at higher bytes.
Beyond today's aggregate rate and pending bytes, measure real permits at issue, lightly loaded single-request throughput,
guard outcomes, touched bytes **and contiguous runs** even on coarse reads, and unresolved speculative bytes per scan.
`reviews/codex-depth.md:36–49,255–288` anticipates the permit and budget problem. Do not infer a production win here.
Sizes borrow from `rounds/{objstore.md:93–145,dfstats.md:43–60}`. These are synthetic cases. No Q6 trace replay,
Lance mini-blocks (`formats.md:55`) or variable URL decode imbalance (`tail16.md:32–55`) to validate those predictions.
Reproduce here with `bash build.sh test && bash build.sh`, then `target/debug/price test > target/test.csv`
and `python3 -B report.py target/test.csv > results.txt`. Use `dev` for even seeds.

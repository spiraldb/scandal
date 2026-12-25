# A byte window cuts waste and costs a round trip on short full scans

**Keep one running mean for the time target. Preserve the option to refine after filtering.**
A window limits undecided purchases. It gives no guarantee on total waste or stalls.
If worst-case bytes matter more, give that mean a window of four filter bodies to start.
It cuts byte p95 from 57.54× to 2.81× and worst from 2,129× to 34.83× on these cases.
It loses by over 5% to the faster of early and late in 39.41% of pairs, up from 20.65%.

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
No history-free rule qualified. The 2% test uses aggregate time. No candidate comes close on every workload.

## A per-scan window trades fewer wasted bytes for longer stalls

Of [81 windows](study.md#window-extension-locked-on-even-seeds), the fastest (`m-t2-dp`) trailed two means
by 2.56% on development and 2.99% here. None passed either 2% test. Greedy at ¼ trip cost another 0.58% time
and 4.32% GM bytes on development. Both hit 2,129×. The fastest window to cut both byte tails started at
one body per worker. It costs **7.33%** over one mean here. Its worst time is 17.70× on the shared store, seed 19.
D doubles per fully used piece and A adds its size. On any waste P scales by the fraction used and H halves.
Greedy takes the next piece in column order. Mean tests `singlehalf` first. Trip uses single-request rate.

|Window and gate|Elapsed ×|Bytes ×|GM time / bytes|Loss|
|---|---:|---:|---:|---:|
|¼ trip, greedy DP|1.057 / 1.594 / 16.66|1 / 35.52 / 2129|1.140 / 1.643|29.65%|
|½ trip, mean DP|1.047 / 1.580 / 16.66|1 / 15.30 / 2129|1.133 / 1.579|29.14%|
|4 GETs, mean DP|1.031 / 1.767 / 17.70|1 / 27.69 / 2129|1.142 / 1.618|25.40%|
|4 bodies, greedy DP|1.100 / 1.967 / 17.70|1 / 5.03 / 34.83|1.227 / 1.270|44.68%|
|4 bodies, mean fixed|1.139 / 1.952 / 17.70|1 / 2.79 / 34.83|1.250 / 1.142|46.77%|
|4 bodies, mean AH|1.118 / 1.952 / 17.70|1 / 2.81 / 34.83|1.234 / 1.145|44.00%|
|4 bodies, mean AP|1.118 / 1.952 / 17.70|1 / 2.81 / 34.83|1.235 / 1.145|43.97%|
|4 bodies, mean DH|1.092 / 1.943 / 17.70|1 / 2.81 / 34.83|1.200 / 1.150|39.60%|
|**4 bodies, mean DP**|**1.092 / 1.943 / 17.70**|**1 / 2.81 / 34.83**|**1.198 / 1.148**|**39.41%**|
|1/64 trip, greedy AH|1.144 / 2.081 / 16.66|1 / 2.62 / 21.82|1.284 / 1.096|47.32%|

The [frontier](results.txt) includes two means at half trip, price with .01 hit and coverage priors
(1.186 time, 3.93 / 104 byte tails), four-body DP with mean, the fixed four-body window and always late.
Two means with a .25 prior beat `singlehalf` on time and p95 at equal worst. The protocol favors simplicity.
Restoring only the body threshold to greedy at four bodies gives 1.215 time and 3.45 p95. The mean helps.
At 1/64 trip with additive growth the mean makes no visible difference. Pieces too large to buy cannot train the window.

For `m-b4-dp`, always read the dictionary. Required reads bypass the window. For `singlehalf` omit the budget
check, charge and settlement. Even joined bytes count. GET mode charges a join once until its last verdict.
```text
B = single_request_rate * latency / 2
floor = workers * body_bytes
window, open = floor, 0
mean() = (0.5 + sum(page_fractions)) / (1 + settled_groups)
try_early(x, eligible):
    if not eligible: return
    if not permit_or_join(x) or open + x > window: stop_wave()
    open += x
    issue_whole(x)
with_dictionary: try_early(body_bytes, body_bytes < B)
on_body_start: for x in outputs: try_early(x, mean() * B > (1 - mean()) * x)
on_nonempty_mask: refine_deferred_if(untouched_bytes > index_bytes + B)
settle(x, used_fraction):
    open -= x
    window = clamp(window * (2 if used_fraction == 1 else used_fraction), floor, memory)
```
Release charges on evidence, even if the transfer is still running. An inconclusive dictionary credits or starts the body.
Settle outputs by mask coverage. Count each group once even on coarse reads. Rejection gives zero for all pieces.

- **Cold store, scattered, median.** Full narrow 64 groups, first / drain 33 / 182 ms with one mean or early,
  62 / 212 with four-body DP. Cold bytes fall from 4.91 MB to 5,824 B. Two full groups take 31.52 → 61.53 ms
  at identical bytes. For 64 wide groups, early / mean / bounded take 232 / 256 / 272 ms. For two, 56 / 89 / 89 ms.
- **Rejections.** For 48 narrow store proofs without tails, one mean → four-body DP takes 60 ms / 4.91 MB → 30 ms / 4,672 B (52 GETs).
  Two wide store proofs (seed 1) give the 34.83× worst, 380,462 B vs 10,922. One GET can carry both outputs.
- **One mean → four-body DP**, GM time and byte p95 / max. Small 1.176 → 1.328, 684 / 2129 → 5.22 / 34.83.
  LIMIT 100 gives 1.161 → 1.311, 19.31 / 259 → 5.20 / 23.73. Three scans give 1.093 → 1.137, 75.69 / 1355 → 2.30 / 12.53.
- **Drift.** Wide scattered store, four groups in memory, 32 full then 32 empty. Median second-half MB fall
  from 73.76 to 16.22 (fixed 6.09, late 1.47). Reversed, the mean holds back recovery, 1064 → 1060 ms vs 821 greedy.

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
- **Tail.** Store seed 19, 64 empty scattered narrow groups. Price issued 221 GETs, one mean 191, late 75.
  Both reached a 500 ms draw versus 60 ms late and 30 ms oracle. Four-body DP with one mean issued 79 GETs in 60 ms.
- **Clustering.** At .001 on 64 wide scattered store groups without tails, price took 95 ms / 12.52 MB clustered
  versus 302 ms / 124.17 MB spread (951 GETs). Early took 161 ms spread. Physical coverage alone misses run count.
- **Oscillation.** Count changes of the two pre-mask actions between successive body starts. Tight slow, wide adjacent,
  .001 spread gave price median 30 changes and 19 immediate reversals in 64 groups. It still beat min by 6.6%.
  The largest cell median for one mean was five reversals. These include permit effects, with no reissue of a committed leaf.
- **Sensitivity.** GM time / byte p95 for one mean with .25 and .75 prior was 1.118 / 6.84 and 1.096 / 60.64.
  Weight .25 and 4 gave 1.116 / 38.54 and 1.120 / 73.67. Quarter and full trip gave 1.133 / 16.66 and 1.123 / 68.29.
  Worst stayed 2,129×. With four-body DP these prior and weight changes moved GM time by <.001 and left both byte
  tails unchanged. Quarter and full trip gave 1.210 / 2.76 and 1.217 / 3.67. Growth ×1.5 and ×4 gave 1.203 / 2.81
  and 1.189 / 2.82, still 34.83 worst. Starting at two and eight bodies gave 1.203 / 2.71 and 1.190 / 3.03.
  Eight raised worst to 94.09×. These checks were excluded from selection.

## What to measure before building
The serial dictionary calculation works. The local estimate treats today's spare slots as free of future demand.
Charging a shared wait once within a group did not fix that. Independent leaf prices ran slightly faster at higher bytes.
Beyond today's aggregate rate and pending bytes, measure real permits at issue, lightly loaded single-request throughput,
guard outcomes, touched bytes **and contiguous runs** even on coarse reads, and unresolved speculative bytes per scan.
`reviews/codex-depth.md:36–49,255–288` anticipates the permit and budget problem. Do not infer a production win here.
Sizes borrow from `rounds/{objstore.md:93–145,dfstats.md:43–60}`. These are synthetic cases. No Q6 trace replay,
Lance mini-blocks (`formats.md:55`) or variable URL decode imbalance (`tail16.md:32–55`) to validate those predictions.
Reproduce here with `bash build.sh test && bash build.sh` and the two short runs in [study.md](study.md#reading-the-files).

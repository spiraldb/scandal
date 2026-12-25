**The 73/76 result is real in the saved output, but much of its strength comes from the model.** It demonstrates surprisingly good allocation between two kinds of CPU work under stationary conditions. It provides little evidence for the three-role scheduler the owner wants.

I read commit `8dc8276c` and the saved results. No builds, tests or edits. Below, `M` means `crates/scandal-next-core/examples/choice/main.rs`, `Q` means `docs/next/queues.md`, and `A` means `codex-queues-attack.md`.

## 1. What the comparison actually proves

**Verified.** Three problems precede any tuning.

- **There are no I/O workers.** Submission, completion, refilling slots and waking every idle worker cost zero. `starved` counts time with an admissible pending read and a free slot, a condition `submit()` immediately eliminates. Zero starvation is guaranteed by construction. The original experiment explicitly required readers (`M:291–341,354–378`, `Q:201–206`).
- **Taking turns has an arithmetic bug.** One worker, 30 ms latency, 50 µs exploration. `turns` starts at 1. The first two continuations decrement it to 0 and then below zero at 0.10 ms. Checked arithmetic panics. Wrapping arithmetic produces a huge integer whose floating-point fractional part after multiplication is zero. The fractional worker then always explores when its share is positive until the counter recovers (`M:218–221,281–287`). Fix this before trusting the result.
- **“Best fixed” is a shortlist.** At 64 workers it tries 16 preset splits plus three near the exact CPU optimum. It skips 7, for example, on plain scans. Nineteen cases have one worker and compare against eager exploration. Fixed gets hindsight and exact costs for candidate selection. Both obey the same submission bank, but only fixed limits exploration by memory. The rule can accumulate pending work beyond it. `same` caps fixed at the rule's observed peak, without correcting that asymmetry (`M:145–147,210–229,389–407,457–469`).

All three misses are stragglers. Their ratios are 1.021, 1.025 and 1.038, falling to 1.005, 0.983 and 0.988 under `same` (`choice.txt:27,69,76`). The cap matters.

**Verified.** The rule knows exact decode duration, exploration cost after one sample, host service time when service *starts*, and globally current counts after every individual event. Read latency is learned on landing. Simultaneous events are serialized with decisions between them. The proposed counters publish once per packet (`M:237–242,263–268,305–330,362–378`, `Q:85–93`).

## 2. What changes outside the model

**Inferences from the formula** (`M:158–207`). In milliseconds, with exploration cost \(e\), drain \(D\), lead \(L\), and stock \(S\), requested explorers are

\[
E=e[2D-S/(L+1)],\qquad D=\min(W/(1+e),H,F/L\text{ when full}).
\]

- **Reading costs CPU.** With 11 workers, exploration 0.125 ms, reading 0.25 ms and decoding 1 ms, capacity is 8 packets/ms. Exactly 1 explorer, 2 readers, 8 decoders. The model predicts 9.78 packets/ms.
- **Blocking reads.** Two readers at 30 ms supply 0.067 packets/ms. Feeding eight decoders requires 240 concurrent reads. No CPU role adjustment closes that gap.
- **Late reads.** At four packets/ms and 30 ms latency, target stock is 124. Two sequential read waves require roughly 240 outstanding jobs to sustain that rate. Counting individual flights instead overstates runnable work when several supply one job. The simulated filter merely changes exploration cost (`M:428–436`, `A:70–74`).
- **Stale counters and staggered finishes.** Eight workers, \(e=1,L=0\), give \(E=8-S\). Synchronized decisions at stock 3 produce five explorers and three decoders, then stock 5 reverses them. One packet of observation delay gives \(x_{t+1}=x_t-2x_{t-1}\) around equilibrium, an unstable recurrence. Staggering can damp this, but a 1 ms spread also consumes four packets of reserve.
- **Threefold error.** If decoding actually takes ⅓ ms, six explorers and two decoders sustain six/ms. At 30 ms, their 180 flights alone reduce the formula's explorer request to 2.19.
- **Changing load.** After exploration falls from 1 to 0.05 ms, eight samples still estimate 0.376 ms. At eight workers the equilibrium request remains 2.19 explorers versus 0.38 needed (`M:268`).
- **Two scans.** Two eight-worker scans with \(e=1\) sharing four packets/ms each target 124 packets, twice the aggregate requirement while neither sees full slots.

## 3. Simplify and try to break it

**Recommendation.** Write supply as \(D+(T-S)/(L+1)\), where \(T=D(L+1)\). The 2 encodes the correction gain. Keep workers assigned by measured service demand \(eD,rD,dD\). Let only the boundary worker change when stock crosses the target by a packet. Drop golden-ratio turns. Compare against a mean lead before accepting the maximum of eight, which lets one 600 ms landing inflate a four/ms target from 124 to 2,404. Measure empty time, peak stock and switches alongside elapsed time.

**Four refuting scans**, each against exhaustive fixed splits with identical memory and read-ahead:

1. Eleven workers with the reading costs above, then blocking reads.
2. A 1% filter with clustered versus scattered survivors and late projection reads.
3. Eight workers with threefold decode variation, delayed counters, randomized finish phases and a halfway cost reversal.
4. Two scans sharing a saturated device, one ordered with a stalled head and tight memory.

**Verdict: do not believe it.**
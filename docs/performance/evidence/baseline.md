# Choosing the next filter at fixed physical boundaries

The cheaper filter changes across domains. Across eight independently opened
domains, the best fixed order read **2,032,340 bytes in 20 waves**. Replaying
the cheaper order for each domain needed **1,901,180 bytes in 16 waves**.
The schedule, physical cuts, projection and resident evidence were identical.
This establishes headroom. It gives no credit to a predictor for knowing
the winners after the fact.

## Controls

The [fixture](../../../crates/scandal-parquet/tests/acquisition.rs) writes one
Parquet row group with 24 units. A and B use 4 and 6 units per page. Row
and rate use 12 and 8. One worker returns the ordered row and row × rate,
optionally with A. Every run checks the physical page starts, all returned
values and validity, and credit release. The ordinary test uses one row per
unit. Timed trials use 1,024. Fresh scans with equal priors reverse the two
infallible comparisons in the request. AlwaysLate prevents speculative
reads. The test checks the first dispatch wave and the required and forbidden
pages. Learning does not carry across these independent scans.

* In BFirst, A excludes everything outside [4,12), proves [4,8) and leaves
  [8,12) unresolved. B already holds on [0,6). Of the next six units,
  only 6 and 7 match. Doing B first saves the uncertain A page. Projecting
  A still requires [4,8).
* The mirror proves A on [8,12) and B on [6,12). A selects 6 and 7 in its
  uncertain page, saving the first B page.
* In Positive, all 24,576 rows survive. The resident answer eliminated
  the entire 196,740-byte filter column. The decoded control preserved
  offsets while omitting both footer and page statistics on the filter
  inputs. Its truth and projection are checked against the same scalar oracle.

## Results

[1,160 scans](fixed.csv) cover five shuffled sequences, both delivery modes,
both projections, three optional evidence policies and decoded controls.
Adaptive, WaitForEvidence and SkipOptionalEvidence all consume resident
proofs. None of these cases requires a cold index. Figures below are
Adaptive medians over 20 domains per row. Times in ms start before scan
construction, after footer loading, and include materialization. Each real
30 ms wait covers a concurrent wave on a memory-backed object. This driver
does not impose a bandwidth cap.

| Domain | First | Bytes | Waves | Local first / done | Delayed first / done |
| --- | --- | ---: | ---: | ---: | ---: |
| AFirst | A | 262,235 | 2 | 0.536 / 0.548 | 61.303 / 61.320 |
| AFirst | B | 311,409 | 3 | 0.578 / 0.597 | 91.661 / 91.677 |
| BFirst | A | 245,850 | 3 | 0.554 / 0.564 | 91.674 / 91.693 |
| BFirst | B | 213,060 | 2 | 0.530 / 0.540 | 61.310 / 61.324 |

For the eight-domain sequences, A then B, B then A and the per-domain
byte minimum took 4.503, 4.728 and 4.535 ms locally and 613.128, 612.282
and 490.647 ms delayed (medians of sums). Fixed A saved bytes over fixed
B but had no clear delayed advantage. With A projected the three delayed
totals were 613.629, 612.493 and 492.013 ms. The cheap order can be worth
a whole round trip and still lose locally. No scheduling policy changes here.

## Diagnostic coverage and timing noise

[Decoder counters](pages.csv) come from separate builds. Each capture is
local to the compute thread and one object. Filter batches and probe
decisions have separate identifiers. The host joins targets to physical IDs
within a single dispatch wave, records completion, and associates a decode
only with a prior completed range covering the entire stored page. The
linked count includes only decisions whose own ranges intersect that page.
Ambiguous decodes are counted separately. In Wide at remote pricing, 160
decodes have multiple possible suppliers. No inference about unique
consumers is justified there. Physical bytes count every issued transfer
once. The controlled drains leave zero unsettled reads. This is not a
measure of speculative waste. Scope counters count newly proven live
(row, predicate) pairs at commit, so an earlier proof can count even when
a later one rejects the row. Exact rows exclude value-table and format
hook work. Repeated decodes counted 40 on Misaligned, 140 on Wide and
zero repeated codec calls on both. Dictionary made 61 codec calls.

The [first series](unchanged.csv) and [confirmation](confirmation.csv) each
rotate the same parent binary twice and the observer-disabled candidate
through all six permutations twice. The nine original cases use local
delivery with resident indexes and a 256-row target. The remote pricing
rows in these two files are simulations without sleeps. All physical counts
matched. Across 108 in-memory pairs in the first series, median absolute
unchanged-build differences were 2.15% for wall and 2.56% for first output.
The candidate changed paired medians by +1.20% and −1.91% respectively.

Investigating the 3% gate, Misaligned local and Aligned remote pricing
showed +3.78% and +3.32% wall against parent, but +0.98% and +1.51%
against the identical repeat. A second series on the same binaries gave
−0.12% and +0.21% against parent and +1.80% and +1.33% against repeat.
An earlier prototype also showed a 9.32% first-output regression. After
marking diagnostic callbacks cold and keeping the original unobserved
scan entry point, that signal did not persist. The node was shared. Small
differences are inconclusive and these runs do not authorize rollout.

## Reproduce

Use the trusted Ohm subshell. Build the parent at `b26840a9` and the
candidate separately. Keep binaries from each build, then rotate the
parent, repeat and candidate in that order's six permutations. Pin ordered
runs to CPU 27 and acquisition to CPU 21. Run the diagnostics separately.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal-parquet --test predicate_work --no-run
taskset -c 27 "$work" --ignored --exact predicate_work --nocapture
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal-parquet --test acquisition --no-run
for seed in 152 153 154 155 156; do
  for delay in 0 30; do
    SCANDAL_SEED="$seed" SCANDAL_DELAY_MS="$delay" taskset -c 21 "$acquisition" \
      --ignored --exact matched_orders --nocapture
  done
done
cargo +ohm test --profile ci --locked -p scandal-parquet --features page-trace \
  --test acquisition --test predicate_work -- --include-ignored --test-threads=1 --nocapture
```

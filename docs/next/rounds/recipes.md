# Engine recipes

Use recipes::Engine with the seam. Rows implements its Selection directly.
Bytes wraps a Vortex ByteBuffer. Arbitrary slices share storage. Joining separate buffers copies.
Work, scopes, order, selection, generation, prices and sharing belong to the frontier.
- Narrow takes a packed ArrayRef and its prior Rows. The ask supplies the subset.
- Eval entries takes a bound part and one values ArrayRef, complete or already sliced.
  Ask under all of the keyed range in entry coordinates. No code or selection dependency.
  A failed vector evaluation retries individual entries and stores their results.
  A selected code raises its error only when reached through AND, OR or CASE.
  This preserves D62 sharing without coupling a shared slot to its first batch's guards.
- Residual::new takes a Split and input counts in part order. Supply ascending entry
  ranges for each values part, packed arrays for other parts, the root for an unsplit leaf.
  Supply only rows reaching this conjunct after its prior guards.
  Conjunct returns Rows in original coordinates. Only the final test collapses null to false.
- Project takes the split of the bound Emit::Project expression and returns an ArrayRef.
  Host structs retain dictionary columns. Aggregate and unnest can supply their own Emit recipes.
  No frontier or host migration in this change.

The oracle compares 20,000 seeded dictionaries against plain selected i32, i64 and f64 rows.
Selection probabilities are 0, 0.1, 50, 99.9 and 100%. Each nonempty case with seed divisible by 17
also compares projected truth and validity. Separate tests demand and skip division by zero.
2,000 generated_cases seeds passed in 6,250 executions with Ohm defaults disabled for custom-labels.
Sparse tables, failed vectors and fallible residual guards use scalar lookup. Step weights estimate
array or result storage and do not deduplicate shared allocations.

Before the pieces review, loc.py counted 422 production lines in recipes, net +378 with the present loop still using shared code.
The corresponding HEAD slices total 83 lines, including selection.rs 9–17, condition.rs 116–123,
379–393 and 426–430, plan/dict.rs 164–190, region/values.rs 157–185 and batch.rs 158.
They cover the kernels and stand-in trait. They lack seam bindings, range assembly and deferred failures.

Divan recipes bench, 65,536 inputs per call, Ohm release, LTO off, 16 codegen units. Run the binary with --test first.
Both sides read and decode nothing. The baseline runs the present kernels without locks, ledger or
proof summaries. RECIPE_CPU=1 under quiet.sh alternates five rounds, median thread CPU ns per call.

Recipe | Outputs each | Present | Recipe CPU
---|---:|---:|---:
Entries | 65,536 | 173800 | 175037
Conjunct | 32,768 | 167946 | 171356
Narrow | 32,768 | 8782 | 9763
Project | 65,536 | 176624 | 182594

Only Narrow exceeds 5% (+11%). Equal compaction work predicted equal cost.
The recipe also validates the subset, creates a context and weighs and wraps its output.
Keep the check. This comparison does not isolate the cost of each addition.

## Pieces review

The new shared-table test passed on the original recipe. A null code guarded by CASE
returns 42, a valid code returns 7, and demanding the cast on the null fails. The old
splitter test interpreter failed the first assertion with `Cannot cast AllInvalid to NonNullable`.
It chose eager evaluation from the rebound values expression alone.

`Lookup` now evaluates residuals for packed batches and recursive test columns. Only the
part lookup differs. They share typed nulls, validity, dictionary gather, list ranges,
reductions and CASE and three-valued boolean demand. Flat Vortex arrays remain the
independent oracle. A mixed-field division tests a guard that stays in the residual.

A part can be priced for whole-table sharing even if it can fail. A failed vector is
retried entry by entry. Only a demanded entry propagates its error. A missing code or
invalid struct uses the original expression on a typed null. The vector path can probe
the null result and falls back to lazy evaluation on error. Guards around potentially
failing expressions still have to stay visible to the residual. D62 pricing belongs to
the frontier. Supply only parts admitted by the splitter to the entries recipe.

For list views, length reads sizes and optional validity. Reconstruction and reduction
use checked start plus size. Ordinary lists use successive offsets. Tests exercise a
gap, a reversed mapping and a null parent, with child positions from [split](split.md).

Ohm passed all 20 tests selected by `cargo +ohm test -p scandal-next --lib -- split:: recipes::`,
including both 20,000-case oracles. The separate 2,000-seed generated suite passed
6,250 executions. The earlier recipe CPU measurements above were not rerun.

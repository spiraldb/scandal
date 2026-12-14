# Predicate dependencies and cache lifetime

A decoded column may be released when no payload or unresolved consumer
needs it. The filter cursor alone cannot tell us this. An earlier hook
may have declined, a sibling may have completed the last outstanding
rows, or a generation may have changed. The worker consults live versions.
Compute uses its dispatch snapshot. Before waiting for payload, the worker
also drops columns whose last use accepted every row. The packed-leaf
control projects a different field and requires one transfer and one
decode for the whole struct.

Flat predicates share one reverse index in the compiled program. We
only visit populated cache entries. The common ordered walk starts
after the committing consumer and wraps around for outstanding earlier
uses. Nested inputs still use the actual path and layout. A test compares
incremental remaining-use counters to recounting all predicates and to
the resident slot decision. Keeping those mutable counters in production
would add invalidation on every promotion, decline and version transition.
A highly shared field can still require a linear search in the worst case.

The parent already stored sparse field proofs. Keeping the first indexed
contribution inline saves the map allocation for one positive proof.
Further contributions use sparse overflow and union within the source's
zone coordinates. The lease owns dense satisfaction. This keeps storage
linear in predicates and actual contributions, excluding masks.

## Matched results

One 1,024-row scan with 64 distinct predicates, one worker, no zone
proofs. Time covers scan construction through checked output from a
precompiled request. Allocation counts are from separate Divan runs.
SharedFilter projects a separate row ID. Its filter column decodes once.

| Input | Allocations before → after | CPU µs before → after | Paired CPU change |
| --- | ---: | ---: | ---: |
| Disjoint | 8,008 → 1,897 | 644 → 344 | −46.8% |
| Shared, projected | 8,197 → 2,086 | 588 → 320 | −45.0% |
| SharedFilter | 8,195 → 2,084 | 586 → 328 | −43.4% |

The [36-case matrix](scaling-results.csv) and [wall samples](scaling-samples.csv)
use six alternating pairs of processes with seven trials each. Partial
proofs saved 7.2% on 64 disjoint filters, only 0.7% on SharedFilter where
each unresolved scope requires a fresh decode. Fully proven cases saved
64 allocations at width 64. The one-filter disjoint wall median rose 3.07%
in short batches. [Ten longer pairs](scaling-cpu.csv) with Linux thread
CPU samples measured −1.03% wall and −2.69% CPU there. At widths one and
two the largest paired median CPU increase was 1.36%. Changes of this
size remain inconclusive on this shared machine.

[648 real-file controls](scaling-controls.csv) repeat the [baseline](baseline.md)
rotation with an unchanged repeat and twelve trials per build. All
read counts, bytes, page touches, output counts and sampled reservation
and segment peaks matched. Across nine layouts and two price profiles,
the largest paired median increases were 0.37% wall and 0.56% first output.
The 30 ms rows use serial pricing with local delivery. No ordering or
window policy changed. The synthetic cases have no physical reads.
Neither fixture measures request compilation or every transient allocation.
The long CPU run includes the packed-layout refinement made after the
short matrix and controls. Those fixtures use separate physical fields.

## Reproduction

Use the [baseline build profile](baseline.md) on CPU 27. Copy just the
scaling fixtures and bench registration onto the parent for comparisons.
The parent for the scaling driver was bb0e0787. The real-file comparison
used the optimized observer-disabled baseline from A1. A2 changed tests
only on that path. Run each ignored driver separately from its built
binary with one test thread. Alternate parent and candidate.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal --test predicate_scaling --no-run
taskset -c 27 "$binary" --ignored --exact predicate_scaling --nocapture
taskset -c 27 "$binary" --ignored --exact predicate_cpu --nocapture
cargo +ohm bench --profile ci --locked -p scandal-bench --bench predicate_scaling \
  -- --sample-count 5 --sample-size 1
```

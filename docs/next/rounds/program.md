# Query binding and the two shape budgets

[The shape design and measurements](../shape.md) give the paired Callgrind results
and reproduction command. Keep step 1. On LIKE the seventh group costs 473 Ir per
binding including retirement, and 8,762 per choice. Proceed with step 2 and test
incremental facts together with competition before committing to a core rewrite.
The droppable probe commit is `86bd5e61`. The production tree has no instrumentation.

Step 1 reuses the group kernel bound by this branch. It binds context, table
eligibility and ordinals per query. Each aggregate argument keeps its field and
validity requirement alongside the paths because those paths alone cannot identify
a direct field or a validity-only count. Natural batch ends and projected concat
coverage can both avoid bitmap ranks. Tests for context setup, table paths, field
lookups, batch cuts and sparse coverage each failed on the unmodified path and
pass with the change. The two probe comparisons also reject deliberately wrong
results. All four ordered traces match, including keyed reads, goals and recipes.

## Checks on ngates/sn-program

All builds use Ohm 1.100.0-18, offline with six jobs. Release uses 16 codegen
units and no LTO. The example, Parquet and generated checks use
`-Zohm-defaults=no` with both trust opt-ins unset for the shared build cache.
Callgrind ran through quiet.sh. No wall times or threaded throughput measured.

| Check | Result |
|---|---|
| scandal-next library | 527 passed including `a_chunk_that_describes_itself`. The existing empty projection lookahead test stays ignored. |
| lattice_review and ownreview | 6 and 2 passed. Ran ignored mixed separately for 2,000 cases each with and without PAGES=1. Both passed. |
| scandal-next-core library | 23 passed |
| scandal-next-parquet differential, release | 20 passed. The file-specific exact_reads probe stays ignored. |
| scandal generated_execution, ci profile, SCANDAL_CASE_COUNT=2000 | 2,000 seeds, 6,250 executions, zero skipped, all passed |

An additional comparison uses the 18 roundsreview probes from `af8668c0`, absent on
this branch. Only their trailer constructor was adapted to the local Cell API.
Both control and step 1 pass nine and fail the same nine. The temporary module
is excluded from the branch. The outstanding failures are

* `adjacent_output_can_share_a_guard_but_not_its_debt`
* `aligned_pages_share_one_offer_and_refund_only_the_requested_slices`
* `bounded_nested_discovery`
* `dictionary_can_exclude_without_opening_codes`
* `funded_trailers_recover_from_a_large_file`
* `one_in_a_thousand`
* `ranked_packed_payloads`
* `rejected_pages_spend_one_scan_allowance_even_without_clock_samples`
* `width_lives_with_lattice`

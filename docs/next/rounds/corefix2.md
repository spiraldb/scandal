# Corefix2

## Reproductions and changes

All five failed before the corresponding production changes.

1. `failed_zones_cannot_rule_out_nulls_for_a_dictionary` returned zero rows instead of the null row. A failed zone proof now records zero decisions in the ledger and skips null-count extraction.
2. `delivery_renews_merged_wakes` had no wake for batch two. `loom_delivery_renews_merged_wakes` also failed at `pending.load(SeqCst)`. A single read covered two batches. Three workers were idle and the host kept one pending bit. Removed the outstanding wake count. Read and slot completion now count actual transitions out of parking. Delivery checks for runnable work again.
3. `a_panic_on_an_io_thread_ends_the_scan` aborted with SIGABRT after `wake 0` and `wake 1` (“panic in a destructor during cleanup”). Emergency shutdown catches each callback panic separately so it can try the remaining workers and propagate the original panic.
4. `negated_dynamic_bound_skips_evidence_reads` fetched 100 bytes of zones before the 800 projected bytes. Zone and dictionary offers and rechecks now skip nonmonotone dynamic conditions. Monotone bounds without values remain eligible. Required guard evaluation is unchanged.
5. `peak_counts_unparsed_cells_without_adding_runway` reported 100 bytes with 1,000 reserved and zero pending. The first fixture dropped the slot before completion and retained nothing. Holding it through completion reproduced the undercount. The former opened-byte counter now tracks inputs from registration to release and the values that replace them. Arrival and renewed demand leave that total alone.

## Parallel exploration and hosts

The original `a_task_wakes_one_worker` and new `splitting_the_frontier_announces_the_remainder_once` passed on the base. Limiting completions alone kept the first passing but failed the second with two wakes for one remainder. Claiming a split had announced it already. Exploration now bounds notifications by newly added work.

Even threaded oracle seeds merge pending step notifications. Odd seeds keep counted notifications. A merging host passes terminal notification along to its peers. The host still has to service pending notifications and arrange for shutdown to reach all workers.

## DuckDB

`crates/scandal-next-duckdb/src/directory.rs` uses `Cell::with_likely` for metadata blocks. The API and its speculation support stay.

## Verification

- Release library tests passed 51 of 52, including both wake-count checks and all five regressions. The known failure `a_chunk_that_describes_itself` saw 160,000 bytes read before the filter ran, expected zero.
- Simulated oracle passed 20,000 of 20,000 seeds starting at zero. It recorded 926,518 reads, zero waste-counter differences, repeat reads in 7,340 cases and repeated metadata parsing in 4,807 cases.
- Threaded oracle passed 20,000 of 20,000 seeds starting at zero, including 10,000 with merged step wakes. It recorded 886,604 reads, zero waste-counter differences and repeated metadata parsing in 5,130 cases.
- All seven Loom models passed with the target-scoped `--cfg loom`, profile ci, feature loom and preemption bound three. `scripts/check-loom-log.sh` accepted the log. The merged-wake model explored six interleavings. The initial polling version hit Loom's branch limit after the fix. A bounded atomic-swap version also failed to observe the first notification after join. The final model uses the threaded host's mutex-protected pending bit and checks consumption before or after completion. It does not establish a guarantee for arbitrary lock-free notification implementations.
- The wake regression covers the review's three sleepers and two tasks. Delivery can renew a notification while the scan still counts idle workers. A host merging every notification after all idle workers have been counted as woken must ensure a worker continues to drain work. Arbitrarily dropping wakes is unsupported.
- Only scandal-next was tested. No old-engine generated cases, reader suites, workspace builds, formatting or Clippy runs.
- With the final mutex-based fixture, the release library rerun passed all 51 tests selected, excluding only the known failure. `git diff --check` passed.

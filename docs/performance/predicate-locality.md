# Predicate work after compute handoff

The demand-aware Parquet anchor from [the nine-layout experiment](predicate-work.md)
survived the restack. Keep scheduling windows independent of the physical
evidence for each column. A worker can narrow a predicate from a sibling
proof before it prices a cold read. Expensive binding and proof evaluation
can run on the host compute executor. The driver still owns the continuation.

The test compares three builds on the same 30,720-row group. **Develop** is
`3b4a498a` including #166, #168, #169 and #172. **Restack** is `6fb56232`
including #165, #170 and #173. **Optimized** adds the four changes below.
All timing tables use medians of four trials per build unless stated otherwise.
Each scan checks the returned rows against scalar evaluation.

## Where the changes helped

1. **One-zone proofs.** A known minimum or maximum can stay scalar throughout
   proof evaluation. Both representations share widening, truncation, NaN,
   type and null handling. A missing bound retains its nullable representation.
   In an initial three-trial comparison, this change alone moved misaligned
   CPU from 144 to 138 ms and wide CPU from 287 to 265 ms. The full paired
   rerun below includes all four changes.
2. **Parquet cuts.** Validate borrowed page starts only for competitive
   anchors. Walk forward between surviving runs with the existing gallop
   kernel. Empty-index fallback, demand, fanout, ties, byte sizing and sorted
   key handling stay intact. On 16,384 pages and 2,048 disjoint runs, median
   time to produce identical cuts fell from 39.30 ms to 0.054 ms. On 256
   pages and 32 runs it fell from 11.0 to 1.0 µs. These are [seven alternating
   microtrials](locality-windows.csv) of the cut loop with indexes already
   available. They exclude validation and decode.
3. **Staged projections.** Admit independent filter reads over unresolved
   rows under the existing cost gate. An async output stays deferred and
   cannot authorize synchronous decode. Against forced late materialization,
   the deterministic 30 ms test takes two waves versus three for four
   surviving rows (12,288 bytes each) and one versus two for an empty
   intersection (8,192 bytes each). A separate test holds an optional
   transfer open while a rejecting sibling retires the scan.
4. **Vortex proofs.** The format receives ordered statistic requests together.
   Prepare a table once and share clipped statistics within that binding.
   The footer and clipped-table equality probes each issued three compute
   jobs versus four with sequential binding. This measures job count only.

## Single-worker CPU

The [ordered, in-memory trials](locality-cpu.csv) include scan open,
step/complete, synchronous I/O drains and output extraction. CPU is in ms.

| Layout | Develop | Restack | Optimized |
| --- | ---: | ---: | ---: |
| Aligned | 127.5 | 141.0 | 131.5 |
| Misaligned | 128.0 | 142.5 | 137.5 |
| Satisfied | 74.5 | 84.0 | 80.0 |
| Clustered | 56.0 | 64.0 | 58.5 |
| Scattered | 91.0 | 104.5 | 101.0 |
| Shared | 134.0 | 148.0 | 144.5 |
| Dictionary | 120.0 | 133.5 | 128.5 |
| Asymmetric | 125.5 | 139.0 | 135.0 |
| Wide | 266.4 | 290.9 | 268.4 |

**The restack still costs CPU relative to develop.** The optimized build
recovers part of that cost on all nine layouts. Physical reads, bytes and
page intersections match across all three builds. Misaligned uses 180
reads, 558,960 bytes and 300 intersections with 260 distinct data pages.
Intersections count page transfers. They cannot establish decoder invocations.
The ordered driver's number of nonempty drains increased from 123 to 179
on that case. It polls I/O between compute steps.

## Overlapping 30 ms transfers

The [concurrent trials](locality-delayed.csv) start at a barrier after open
and worker registration. Workers drive unordered scans, execute issued work
inline, and park on waiters. A separate pump delays each physical read
independently before returning memory-backed bytes. Wall ends at the last
worker's Done. I/O occupancy measures the union of pending intervals clipped
to that point. Last I/O and pump CPU include any final drain. The harness
checks that reservations return to zero after dropping the scan.

Misaligned with a target of 256 rows, in ms, at 30 ms per transfer

| Workers | Build | First batch | Wall | I/O occupied | Worker CPU sum |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Develop | 293.8 | 413.3 | 362.8 | 84.8 |
| 1 | Restack | 53.9 | 365.4 | 362.0 | 86.0 |
| 1 | Optimized | 53.5 | 365.8 | 362.3 | 85.9 |
| 4 | Develop | 210.8 | 377.5 | 363.1 | 100.9 |
| 4 | Restack | 33.7 | 366.2 | 363.0 | 100.4 |
| 4 | Optimized | 33.7 | 366.7 | 363.1 | 101.7 |

Most of the earlier first batch came with the restack. Four workers leave
under 4 ms without an outstanding transfer in the optimized run. They give
little improvement to total time at this delay. With the in-memory profile,
four workers reduce optimized wall from 83.0 to 23.5 ms. The two profiles
also change what cost the planner sees. This is a synthetic pump with
resident indexes, no server bandwidth limit and up to 16 outstanding reads.
Peak segment reservations reached 4 MiB. These numbers do not predict
production cloud latencies or host pool contention.

A separate software-clock profile of the concurrent 256-row matrix at 499 Hz
recorded 908 samples and zero reported lost samples. Of the unwound stacks,
81 reached `ReadyCompute::execute_with`, 42 included proof application and
29 included single-filter evaluation. They overlap. Across 50 sampled
threads, 149 of 858 successive per-thread sample intervals exceeded 15 ms,
including 49 between 25 and 35 ms. The trace includes test coordination
and worker startup. CPU samples alone cannot distinguish sleeping, runnable
delay or lock contention. The pump occupancy and CPU totals above are the
direct evidence for overlap.

### Counterexamples and sizing

At 30 ms all builds have the same read counts and total bytes for
each layout, worker count and target. At zero delay with four workers, wide
at 256 rows regressed from 302 median reads on develop to 334 on the restack
and 349 optimized. Median transferred bytes rose from 3,578,792 to 3,772,244.
Dictionary also varies by a few small reads. The concurrent trials allow
shared in-flight transfers. The measurements do not isolate a single cause
for this timing sensitivity.

On misaligned data the default produces two batches, six reads and 498,276
bytes. Only two workers emit rows. At four workers and 30 ms this takes
35.7 ms optimized. A single diagnostic run each at 1,024 and 4,096 rows
produced 90 and 24 reads, taking 185.0 and 64.3 ms respectively. The 256
target intentionally stresses boundary crossings. Keep dynamic sizing open
until experiments include more groups, different codecs and competing scans.

## Reproduction

Use Ohm 1.100.0-16 and the trusted build setup in the repository instructions.
The package overrides match the original experiment. Other dependencies use
the CI profile. Run the same fixture on each revision. Copy the delayed
test module and its declaration to both earlier revisions. Set
`DEFAULT_OBJECT_STORE_RTT_NS` to `30_000_000` in older checkouts. On develop only,
omit the new module's Compute arm because that driver already runs inline.
Use the built binary to keep build time out of trials.

```sh
cargo +ohm --config 'profile.ci.package.scandal.opt-level=3' \
  --config 'profile.ci.package.scandal-parquet.opt-level=3' \
  test --profile ci --locked -p scandal-parquet --test predicate_work --no-run
taskset -c 27 "$binary" --ignored --exact predicate_work --nocapture
SCANDAL_TARGETS=default,256 taskset -c 23-28 "$binary" \
  --ignored --exact delayed::delayed_predicate_work --nocapture
SCANDAL_CASES=Misaligned SCANDAL_TARGETS=1024,4096 taskset -c 23-28 "$binary" \
  --ignored --exact delayed::delayed_predicate_work --nocapture
cargo +ohm --config 'profile.ci.package.scandal.opt-level=3' \
  --config 'profile.ci.package.scandal-parquet.opt-level=3' \
  test --profile ci --locked -p scandal-parquet --lib builder::tests -- --include-ignored --nocapture
cargo +ohm test --profile ci --locked --all-features -p scandal --test late_mat_s3_e2e
cargo +ohm test --profile ci --locked --all-features -p scandal-vortex --lib \
  multi_stat_proof_batches_footer_and_clipped_table -- --nocapture
```

Run order was develop/restack/optimized, optimized/restack/develop,
restack/optimized/develop, optimized/develop/restack. Only the in-memory rows from the
ordered fixture enter the CPU table. The concurrent harness supplies the 30 ms data.

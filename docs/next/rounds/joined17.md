# Joined 17 follow-up

From a6d0b9c92, in order.

* 7b4c08943 merged a849e37c4. Kept harden’s whole-batch DataFusion
  export, revision checks and terminal error on partition panic.
  Both hosts pass their native batch size.
* beb78ac79 merged 119c72369 cleanly. Sequence lookup, text order
  across pages and the held-read test came together.
* 4ca91d912 merged 2959131eb. The generic scope inherits sorted keys.
  Scan keeps its page ranks, evaluated values, continuation priority and
  evidence picker. Both drivers use harden’s waiter. A partial repayment
  leaves the waiter registered until repayment or handoff. Discarded
  continuations and memory callbacks leave the queue lock first.

## What is shared

Both reach Arrived::chunk in decode with the same cell, list and codec
handling. decode/prepare handles run boundaries, vector preparation and
compact copies. decode/backing accounts for views. reads owns subscriptions,
formation, charging at pull, landing, returns and traffic. Config::resources
creates one link per execution and uses the supplied bank or a private one.
LinkEstimate now names the core Estimate. Independent executions keep
separate flight counts and link samples even when sharing a bank.

## What remains separate

* Both navigate plans and decide when to refine. Scan has stretches,
  evidence and live rows. Gather partitions explicit positions by child,
  carrying parent validity and duplicate destinations across waits.
* Admission, urgency, demand and gap limits depend on different heads.
  Scan protects the earliest live output and can cut a suffix. Gather
  protects the oldest announced batch and can evict retained ranges.
* Each has its own worker turns, failure state, ready count and delivery.
  Scan can hand off views of prepared pages. Gather must scatter in
  announcement order and detach sparse results from the source.
  Stats wrappers survive different lifetimes. Physical counters are shared.

## Checks and comparison

The scatter gap now uses the same fitted round trip at shared depth.
The previous formula inverted another slope. The test checks each
wave and the known gap after the host prior fades. A new test parks
gather behind a scan borrowing from its bank, then drops the scan.
The DataFusion handoff test now checks all 70,000 rows exactly once
and the batch cap. Two takes can return alternating spans.

Focused tests passed for keys, text order, link, memory, both host
lifecycles, 20 Loom models and 2,000 cases per generator (scan, worker,
heap, unnest, gather). No full suites or clippy. SQL exercised scan.
Direct gather was tested separately. All 36 stored answer hashes
matched, as did C39. The host lifecycle runs preceded the final
scatter-price cleanup. Loom and link tests passed after it.

[Per-query medians](joined17.csv), a6d0b9c92 → be7d67e52, Ohm release,
eight workers, three alternating pairs. Summed medians over 36 cells
gave 109,685 → 110,507 CPU ms, 29,613 → 29,911 reads and 30.516 →
30.485 GB. C19 was checked separately. No byte loss exceeded 5%.

Three more rotations on the CPU losses over 5% included 7b4c08943
between the endpoints. DataFusion T3/T6/T10 both formats and V-T22
already cost more after harden. Local hits moved from inline NOWAIT
to blocking tasks with reopen and two revision checks per read.
Tracing P-T6 counted 222 → 0 preadv2, 38 → 321 openat and 19 → 587
statx. CPU in the rotations was 327 / 397 / 384 ms.
DuckDB also reopens and checks identity. V-T6 and V-T22 rose at harden
(95 / 100 / 103 and 143 / 154 / 161 ms). V-T22 split one customer
range into five, saving 16 bytes. These counts do not apportion CPU
between checks and scheduling.

DataFusion V-C23 reads rose after harden (1161 / 1170 / 1499).
Winner fetch passes explicit positions. The shared path prices gaps
at concurrent depth and reserves decode room. Of 686 unmatched final
ranges in a trace, 593 lay inside earlier larger reads. The relative
effects of gap pricing and arrival order are unresolved.
DataFusion P-C39 and V-C20, DuckDB P-T3, P-C23 and V-C39 did not repeat
above 5%. Raw samples and traces are under bench/j15plan/j17resultsfinal
and bench/j15plan/j17traces.

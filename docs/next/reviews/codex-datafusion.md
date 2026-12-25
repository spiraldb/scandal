**I would block the merge.** I found two ways to return wrong rows, a reproducible lost-wake interleaving, and failures that disappear across partitions. The shared scan is a reasonable design. Its execution lifetime and notification protocol need work.

This is a read-only review of `8acfb57b...HEAD`. I ran no builds or tests. The cited behavior is verified by reading. The counterexamples are deductions from that behavior.

Paths below abbreviate `crates/scandal-next-datafusion/src` as **A**, `crates/scandal-next/src` as **N**, `crates/scandal-datafusion/src/expr` as **E**, and DataFusion 56's `datafusion-physical-plan/src` as **DF**.

## Findings

**1. Critical — An exact filter can select the wrong rows.**

`A/table.rs:52–59,70–82` trusts the existing translator. `E/string_prefix.rs:228–241,274–296,393–396` recognizes `substr` by function name alone and reports its prefix rewrite as exact. DataFusion explicitly permits overriding built-ins (`datafusion-56.0.0/src/execution/context/mod.rs:1690–1701`).

Register an immutable `substr` UDF with the same signature that returns the last character. On `['ax','xa']`, `WHERE substr(s,1,1) = 'x' LIMIT 1` should return `ax`. The rewrite selects `xa`.

Require the actual built-in implementation or delete this rewrite. Reporting it as inexact still loses `ax`.

**2. Critical — Vortex dictionary codes can prune logical values.**

This is inherited from the reader. `crates/scandal-next-vortex/src/column.rs:48–60` descends into dictionary codes while retaining the logical column type and attaches any child zone map. `stats.rs:34–58` builds statistics from the child's actual type. `N/condition.rs:184–192` checks type equality, which cannot establish that the values have the same meaning.

Consider a dictionary of `UInt16` values `[42,7]` with zoned `UInt16` codes `[0,1,…]`. `WHERE x=42` can reject the entire zone because its maximum code is 1. Dictionary membership alone cannot reject it. Vortex permits separate code layouts (`vortex-layout/src/layouts/dict/mod.rs:71–75,153–170`).

Skip zone evidence while descending through dictionary codes.

**3. High — A retained partition can swallow the only wake.**

A real DataFusion execution is `SELECT a FROM t` using `execute_stream_partitioned` (`DF/execution_plan.rs:1886–1895`). Use two target partitions and one 70,000-row Parquet row group with a single plain INT64 column, no dictionary or page index. This produces two partitions but can produce one batch (`A/exec.rs:82–84`, `N/explore.rs:93–102,435–470`, `N/policy.rs:11–21`).

1. Poll partition zero until pending on its data read. Cancel that `next()` call while retaining the stream.
2. Await partition one's next batch before the read completes.
3. Completion makes one task ready and emits one wake (`N/scan.rs:313–324,750–773`).
4. Tokio assigns the permit to partition zero. Its pending acquisition survives inside `try_unfold` (`A/exec.rs:253–259`, `A/host.rs:96–104`, `futures-util/src/stream/try_stream/try_unfold.rs:95–115`, `tokio/src/sync/batch_semaphore.rs:342–364`).

Partition one waits forever. Dropping partition zero would release the permit.

This uses the public partitioned consumer API. I found no equivalent hang in ordinary `collect`, whose coalescer independently drives each partition (`DF/coalesce_partitions.rs:248–259`).

Replace counted permits with broadcast notification registered before stepping. Delete the core's idle-worker accounting once notification is unconditional.

**4. High — Failure is consumed by one partition.**

A required read error reaching `N/scan.rs:704–706` closes the scan and returns the error to its worker. Another worker sees `Done` at `520–525`. A parser panic records an error that one peer takes (`361–366,521`). Arrow export errors leave the shared scan running (`A/exec.rs:254–256`).

Inject an I/O error with two waiting partitions. One receives an error, the other can receive successful EOF. Ordinary collection generally propagates the first error, but independent consumers cannot establish successful completion.

Store the first terminal failure, return it to every subsequent caller, and broadcast it. Include export failures and reader panics.

**5. High — Runtime shutdown can leave an outstanding read forever.**

`A/host.rs:54,64–67,79–81` captures a runtime handle, discards the blocking task's join handle and constructs its panic guard inside that task.

Execute the plan on runtime A, retain the stream, shut down A and poll on runtime B. Tokio rejects the blocking submission without running the closure (`tokio/src/runtime/blocking/pool.rs:381–385,614–621`). The guard never exists. The scan can remain idle forever (`N/scan.rs:537–542`).

Move an armed failure guard into the closure before submission.

**6. High — Advisory evaluation can bypass a necessary guard.**

`A/exec.rs:202–215` accepts nonvolatile dynamic expressions. `E/dynamic.rs:363–365,415–434` translates potentially fallible snapshots. `N/batch.rs:136–149,235–245` propagates their evaluation errors.

Construct `SortExec(fetch=1, 100/b ASC NULLS LAST) → FilterExec(b<>0) → NextExec`, leaving the guard physical. Feed a batch of ones followed by zeros. TopK publishes `100/b < 100` after the first batch. DataFusion forwards it through the filter (`DF/sorts/sort.rs:1950–1964`, `DF/filter.rs:795–813`, `DF/topk/mod.rs:633–662`). The scan can divide by zero before the guard.

Accept only proven infallible advisory expressions.

**7. Medium — Unstarted partitions prevent cancellation.**

`A/host.rs:34–35,55,109,122–127` counts advertised partitions. `A/exec.rs:125–135` retains the host. Execute only partition zero, consume one batch and drop it. The scan survives, and executing zero again fails. Both cancellation tests create every partition (`tests/end_to_end.rs:103,126`).

Make execution ownership explicit and use `reset_state` for another execution. Simply restarting whenever the live count reaches zero would duplicate rows under sequential partition execution.

**8. Medium — Advisory pruning can add avoidable I/O and stalls.**

A cold `ORDER BY a LIMIT 1` starts with a true dynamic predicate. `N/scan.rs:430–432` still offers it for evidence. `N/evidence.rs:152–180,185–186` admits cold metadata and waits for all of it. Parquet offers page zones at `crates/scandal-next-parquet/src/file.rs:70–77`.

Exclude advisory-only reads. Apply available evidence independently.

## Checks that survived review

- Limit guards cover residual and dynamic filters (`A/table.rs:89`, `A/exec.rs:192–208`). Projection remapping uses indices (`E/mod.rs:328–359`). Mixed file types are rejected (`A/files.rs:67–69`). I found no ordinary null or signed-zero mismatch.
- A loosening bound would permanently lose rows (`N/evidence.rs:211–218`). I found no standard TopK or join producer that requires such loosening. Late arrival alone is safe.
- Global unfiltered row counts are exact for representable totals. `A/exec.rs:222–225` incorrectly labels saturation exact on 32-bit hosts. Return unknown on overflow.
- Reads run on blocking threads. No claimed core task crosses an await (`N/scan.rs:476–495`). Continuous immediately available batches can still monopolize a single-thread runtime (`A/host.rs:97–103`).

## Core changes worth making first

I agree with `/mnt/nvme/sn/codex/host.out.md:85–117,135–155` on four changes.

1. **One bounded `step(now, can_issue)`** returning owned reads that settle on drop. Delete the separate reader pump and its counters.
2. **Broadcast progress with an epoch**, registered before stepping. An epoch alone cannot rescue an unpolled wake recipient.
3. **One execution lifetime and sticky terminal result.** Partition streams borrow that execution.
4. **Separate required predicates from immutable advisory bounds.** Only candidate scans accept tightening. No hard limit, advisory-only reads or waiting.

Keep function identity checking in the adapter and dictionary evidence correctness in the format. Neither needs another scheduler abstraction.
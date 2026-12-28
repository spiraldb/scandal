# DataFusion host

`crates/scandal-next-datafusion` runs DataFusion 56 queries over the new engine, on local Parquet and Vortex files. No change to `scandal-next` or the readers was needed.

**All 22 TPC-H queries and 18 ClickBench-style queries return the rows of DataFusion's own Parquet reader, at 1, 8 and 32 partitions.** The ClickBench file has five columns, so the queries are written for it.

## How it works

- `NextTable` (a `TableProvider`) reads the footers of its files on the blocking pool and joins their plans in one `Concat`. The files must have one type.
- `NextExec` has several partitions that share one `Scan`. Each stream steps the scan on the Tokio thread that polls it. After eight steps without a batch it yields.
- `Idle` waits on a semaphore, and each `Wake::Step` adds one permit. The permit of a stream that is dropped passes to another.
- `Wake::Reads` starts a task on the blocking pool, eight at most. A task reads until nothing is queued and then ends, so there is no pump and no idle thread.
- Each partition can start once per execution. Dropping all live streams stops reader tasks. An unstarted partition can resume the same scan and take any remaining rows, even if a local limit already consumed batches. Replaying a partition requires `reset_state`.

| Pushed down | How |
|---|---|
| Projection | Root columns |
| Filters, exact | What `translate_logical_expr` calls exact. DataFusion drops its own filter |
| Filters, inexact | Used by the scan, and DataFusion filters again |
| Filters, not at all | What cannot be translated, and a filter that can fail if one before it is not exact |
| Limit | For all partitions together, only if all filters are exact |
| Dynamic filters of TopK and joins | As advisory conditions, never below a limit. DataFusion checks them again |

Conversion of expressions comes from `scandal-datafusion` and that of batches from `scandal-tokio`. Four functions of `scandal-datafusion` became public. Both crates bring the old engine as a dependency, but none of it runs.

## Reads and bytes

8 partitions, 8 readers. Counted by the kernel for the process (`/proc/self/io`), footers included, a new session for each query. `scandal-datafusion` runs without its optimizer rules. One run each on an overloaded machine: bytes of queries with dynamic filters and reads of all queries vary between runs.

TPC-H SF1:

| Query | Rows | DataFusion reads, bytes | scandal-datafusion | New | Equal |
|---|---|---|---|---|---|
| Q1 | 4 | 95, 52757602 | 73, 52757097 | 106, 52762578 | true |
| Q2 | 100 | 51, 14686857 | 205, 16435072 | 61, 13769355 | true |
| Q3 | 10 | 184, 67133861 | 286, 67454271 | 222, 66677827 | true |
| Q4 | 5 | 130, 36242667 | 193, 36653823 | 155, 36242667 | true |
| Q5 | 5 | 191, 70143961 | 272, 70275543 | 202, 69226457 | true |
| Q6 | 1 | 103, 48581944 | 133, 48581944 | 235, 48581944 | true |
| Q7 | 4 | 226, 77111520 | 287, 77455457 | 242, 76194017 | true |
| Q8 | 2 | 149, 97015540 | 279, 97547186 | 165, 95639284 | true |
| Q9 | 175 | 153, 103118606 | 322, 105067964 | 105, 103308602 | true |
| Q10 | 20 | 186, 67399851 | 278, 70969716 | 206, 67233841 | true |
| Q11 | 1048 | 28, 14878020 | 179, 16849322 | 32, 13960516 | true |
| Q12 | 2 | 179, 45476043 | 215, 45780038 | 307, 45481526 | true |
| Q13 | 42 | 34, 31827894 | 113, 32916992 | 31, 31369143 | true |
| Q14 | 1 | 157, 70920406 | 179, 70701385 | 170, 70461654 | true |
| Q15 | 1 | 302, 111857919 | 307, 111405569 | 327, 111405569 | true |
| Q16 | 18314 | 20, 5708361 | 93, 4960758 | 31, 4790857 | true |
| Q17 | 1 | 208, 93679289 | 237, 93537813 | 212, 93220537 | true |
| Q18 | 57 | 345, 35147494 | 389, 37109378 | 218, 51097029 | true |
| Q19 | 1 | 159, 70190669 | 336, 71083903 | 295, 69731917 | true |
| Q20 | 186 | 167, 60492444 | 265, 60473723 | 131, 60682440 | true |
| Q21 | 100 | 429, 107067399 | 464, 107227016 | 442, 106608647 | true |
| Q22 | 7 | 25, 11067202 | 89, 14896215 | 32, 10657981 | true |

`clickbench_10m.parquet`:

| Query | Rows | DataFusion reads, bytes | scandal-datafusion | New | Equal |
|---|---|---|---|---|---|
| count | 1 | 45, 524892 | 5, 524385 | 5, 524386 | true |
| count_filter | 1 | 15, 562348 | 120, 576864 | 22, 562349 | true |
| sums | 1 | 15, 90996097 | 285, 90996098 | 104, 90996099 | true |
| distinct | 1 | 15, 11989910 | 145, 11989910 | 15, 11989910 | true |
| point | 100 | 405, 23420831 | 405, 22386002 | 417, 22650330 | true |
| range | 10000 | 9, 753717 | 12, 698631 | 14, 677693 | true |
| like | 1 | 15, 5832051 | 145, 5832051 | 15, 5832051 | true |
| like_group | 3 | 15, 5870011 | 239, 5933583 | 32, 5870011 | true |
| users | 10 | 15, 11989911 | 145, 11989911 | 15, 11989911 | true |
| users_phrases | 10 | 25, 12027872 | 274, 12050204 | 25, 12027872 | true |
| minutes | 10 | 35, 22349231 | 417, 22371571 | 32, 22349231 | true |
| top_time | 10 | 25, 91034061 | 38, 11983310 | 54, 10937617 | true |
| top_wide | 0 | 15, 107807241 | 75, 5832052 | 82, 5832052 | true |
| top_watch | 10 | 15, 92140262 | 155, 91529992 | 232, 35226290 | true |
| length | 10 | 15, 17297573 | 285, 19317653 | 15, 17297573 | true |
| limit_rows | 1 | 5, 524394 | 5, 524394 | 5, 524394 | true |
| limit_filter_rows | 1 | 13, 554762 | 10, 530078 | 7, 528190 | true |
| join | 1 | 207, 19348878 | 207, 19348878 | 197, 19974848 | true |

- **Q18 reads 45% more bytes** than the others. The plan differs: DataFusion's reader has column statistics and gets the semi join the other way round, which gives `lineitem` a selective dynamic filter. That the statistics are the reason was not tested.
- **Filters cost reads:** Q6 takes 235 against 103 and 133, Q12 307 against 179 and 215, for the same bytes. Filter and output columns are no longer read in one wave.
- `top_watch` shows what an advisory TopK bound saves: 35 MB against 92 MB.
- `clickbench_10m.vortex`: rows equal those of `scandal-datafusion` in all 18 queries, with at most as many reads and about the same bytes or fewer (`top_time` 11 against 83 MB).

`translate_logical_expr` rejects every filter that the optimizer offers, because its columns carry the name of the table. This crate removes the names first. From the code, `ScandalTableProvider` has the same problem and gets its filters only later, from the physical optimizer, when the projection already contains their columns.

## What the core's host API lacks

1. **Resolving a cell outside a scan.** The host needs the schema and row count first, so it has its own loop over `inputs`, `parse` and `More`. This is the third copy.
2. **Statistics for a planner.** A `Plan` gives rows and nothing else. Minimum, maximum, null count and size per column exist as evidence, but a host cannot read them from a `ZoneTable`. See Q18.
3. **Memory that the host controls.** `Config.memory` is a number fixed at the start (1 GiB here). DataFusion's memory pool can neither be asked nor ask for memory back.
4. **A changing number of workers.** `Config.workers` divides memory and lookahead. When streams end early, the others keep the small shares.
5. **Workers that go away.** `Wake::Step` wakes one worker that saw `Idle`, and the host has to make sure that this one still polls. A stream that is dropped is handled. A stream that is kept but not polled can swallow a wake while others sleep. Whether any DataFusion operator does this was not examined.
6. **Order per partition.** Output is ordered for the whole scan or not at all, so the host cannot tell DataFusion that partitions are sorted.
7. **A batch size.** Batches have up to 32K rows. DataFusion's setting (8,192) is ignored.
8. **Output expressions and nested fields.** Only root columns can be projected.
9. **Alignment of a read.** The host asks for 64 bytes for Vortex.

## Tests

`tests/end_to_end.rs`, six tests, 15 runs without a failure:

- 13 queries against DataFusion on rows in memory, over 1 and 3 files with small row groups and pages, with 1, 4 and 16 partitions.
- The same on a runtime with a single thread, where a blocking poll would hang.
- What moves into the scan and what stays above it, by plan.
- A filter that fails on rows which the filter before it rejects.
- A stream dropped after one batch and one never polled. The other two still deliver every other row, and the plan runs again afterwards.
- Dropping all streams stops the reads.

## Not done or not run

- Object stores, tables of many files (all footers are read when the table is opened, one after another), files of different types, nested columns, aggregates and count from statistics other than the row count.
- Physical static filters, such as those another rule makes after planning, stay with DataFusion.
- Errors in the middle of a scan, a panicking reader, and a runtime that shuts down during a scan have code or a plan but no test.
- `scandal-datafusion` with its optimizer rules. Time and instructions. The tests of `scandal-datafusion` after the four functions became public.

## Commands

```sh
C=target/release/examples/compare; Q=crates/scandal-next-datafusion/examples/queries
cargo build --release -p scandal-next-datafusion --example compare
$C $Q/tpch.sql lineitem=$D/lineitem.parquet ... [--partitions 32] [--only Q18] [--plan] [--engines df,old,new]
$C $Q/clickbench.sql hits=clickbench_10m.parquet
cargo test --release -p scandal-next-datafusion --test end_to_end
```

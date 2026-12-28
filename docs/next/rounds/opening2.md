# Ownership and wakeups at file open

One allocation backs both views of a read, including slices. Bind and
execution retain the loan until the last charged view drops. A keyed
recipe can retain the underlying buffer independently. Its lifetime
does not depend on a scan or a store hit. Unkeyed consumers keep the
charged view. Joining disjoint buffers still copies. Six credit copies
disappear across Vortex, Parquet and Lance (two each). C0 Vortex query
allocations fall from 34.5 to 27.3 MB, C6 from 37.6 to 30.4 MB.

Only DuckDB handles certified for concurrent positional reads can be
shared. A read guard pins the slot across the read. A writer rechecks,
closes before replacement, checks the new descriptor against the path
and pins the revision before publishing. The revision survives eviction.
There are at most as many slots as pipeline workers. A collision can
require reopening. Bind has a separate handle.

DuckDB Stats lacks ctime. Unix needs a path observation at open, matched
by device and inode, and a path check at delivery to detect replacement,
including on LIMIT. Internal scalar partials need only the final check.
This removes per-read and per-partial checks. C6 on 100 files, including
bind, went from 148 opens and 461 path checks to 101 and 205 on Vortex,
186 and 607 to 101 and 206 on Parquet.

## Who wakes

Publish a gate before testing admission. If the window is closed, leave
it queued. Retirement and read settlement can reopen it. A poll rechecks
after arming. Only the poll admits work, preserving the scheduling policy for
reads. The armed mask and terminal broadcast are unchanged.

Across 20 instrumented C6 runs per format, 1,529/3,980 Vortex and
1,626/4,120 Parquet exposures sampled outside the window. Below are
useful / observed signals to registered waiters. Attribute each to the
first signal until the next step or park, counting a read, CPU turn,
output or end as useful. End is inferred from the next step. A racing
worker can take the work first. Logging affects the races.

| Format | New CPU/output | Reader | Open done | Read done | End | Empty |
|---|---:|---:|---:|---:|---:|---:|
| Vortex before |679/974|43/80|49/112|80/238|76|553|
| Vortex |661/907|47/117|64/142|84/217|86|527|
| Parquet before |555/765|46/98|37/84|73/197|35|433|
| Parquet |446/612|36/77|32/53|45/102|46|285|

Process futex calls also include allocator locks and DuckDB's task pool.
In one C6 Vortex stack trace, 817 of 1,606 wakes had allocator frames
and 175 had RescheduleTask. A registered signal need not cause a syscall.
Whole-process wakes in one C6 trace went from 978 to 1,069 on Vortex
and 970 to 1,195 on Parquet. This count did not improve.

## Eight workers

CPU / current Scandal, fresh processes, ab.py -w 8. Three pairs for
DuckDB C0, C6 and C42, one elsewhere. All 18 answers match stored hashes.

| Host and format | C0 | C6 | C42 | T9 | C36 | C38 | C40 |
|---|---:|---:|---:|---:|---:|---:|---:|
| DuckDB Vortex |1.23|1.32|1.04|0.86|1.17|0.81|1.02|
| DuckDB Parquet |0.75|1.03|0.84|1.00|0.99|0.94|0.81|
| DataFusion Vortex | |0.55| |0.80| | | |
| DataFusion Parquet | |0.26| |0.96| | | |

Nine additional Vortex C6 pairs gave 1.27 against current and 1.02
against 1c7273748. No clear CPU gain. In 12 query-only samples per arm
(1,717 vs 1,385 timer ticks), libc accounted for 686 vs 531 ticks,
including mprotect 119 vs 84 and pread 78 vs 46. Vortex symbols outside
FlatBuffers accounted for 338 vs 218. Both still parse all footer stats.
The measurements do not isolate the remaining cost to a single cause.

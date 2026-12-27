# Joined 14

Join d9acbe2eb and 8a2127e26. Keep the shared bell, suffix handoff and
seat preferences. Memory refusal bypasses the frontier preference. Only
the first live delivery sets borrowing reach, including its advice.
History indexes live visit positions so retirement removes its own entry.
Admission counts direct dependencies and skips the independent suffix.

Merge gaps 561aa882e. Seed 1992 exceeded 300k useful steps as partial
refunds let unrelated strips run while the head still owed memory.
Keep the head and its dependencies moving. Recheck output after arming
and admission after returning a gate that retirement could miss (408,
866). Promote subscriptions once per turn. A single turn could previously
wake the readers between every two subscriptions (1931, 1123).
One landing rang once at 1/8/32/64/128 seats. The successor rang
0/1/1/1/1. With 10k files, time grew as files^1.00 in either order.

## Against joined13

Ohm release, 8a2127e26 (same code as 2823dd566) vs 8bff04fd6.
Alternating short list, SF1 and 100 hits files. All answer hashes agreed.
Five pairs on node 1 at eight workers. Three pairs at 32 on the shared
machine, CPU only. DataFusion V-C20 initially cost 18.5% more CPU.
Restoring the old local pull in isolation left 1.2%. Keep reader preference
and take a newly available local read before dispatching a blocking task.
CPU then fell 2.4% against joined13, minor faults 56k → 49k.

At eight, DataFusion/DuckDB V-C20 1470/1459 reads, V-C23 323/330 MB.
DataFusion P-C23 264 → 256 ms. Short-list changes over 5% follow.

* Eight, DataFusion V-T6/P-T6/P-T9/V-C24 elapsed −12/−8/−6/−7%.
  Same bytes within 1%, CPU −6/−4/−4/−5%. P-C2 CPU +7%, same
  1825 reads. DuckDB V-T1 +9% (60 → 68 reads), V-C24 +6% (same
  bytes). Those three were within 5% on a second five pairs.
  DuckDB V-T9 took 5.01% less time and 4% less CPU at the same bytes.
* 32, V-T1 CPU −14.5/−7.8%, same bytes, fewer rows reached host
  aggregation (1548 → 856 and 1264 → 1152). DuckDB V-C23/P-C23
  CPU −9.4/−8.9%, about 2% fewer bytes each. Timing of Top-K
  tightening varies. The byte difference alone cannot explain the CPU.
  Shared-machine elapsed outliers on DF P-T1/V-T6/V-T9/P-C2/V-C20/P-C24
  and Duck V-T18/P-C2 had CPU within 5%. Duck V-T1 moved opposite
  to CPU. No wall-time conclusions at 32.

P-top, one worker, five pairs of three-round medians. At 30 ms
476 → 485 ms (128 reads, 50.8 MB). At 1 ms 191 → 230 ms
(128 → 138 reads, 50.8 → 61.4 MB), repeat 195 → 225. The bound
depends on which files are ready for the next visit. Both builds can
finish near 190 ms at 128 reads. Another rotation gave 202/194/228
for joined13/merged/formatted, 130/130/136 reads. The 1 ms target
is not reliable. No timing threshold added.

## What scales

Median process CPU per input row, three alternating pairs against the
host reader (Vortex V1 or native Parquet). V-T6 SF10 and P-T1 SF30.
First column ns, others multiples of one worker. Eight physical cores on
one socket, 16 physical on two, 32 with SMT. S uses 16 siblings on one
socket. R binds allocations to the other socket at eight.

|Host and reader|1|8|16|32|S|R|
|---|---:|---:|---:|---:|---:|---:|
|DF V-T6 cursor|9.76|1.37|1.68|2.35|1.91|1.39|
|DF V-T6 native|12.96|1.37|1.64|2.19|1.74|1.31|
|DF P-T1 cursor|72.87|1.24|1.36|1.82|1.76|1.31|
|DF P-T1 native|134.44|1.10|1.17|1.89|1.79|1.13|
|Duck V-T6 cursor|10.52|1.13|1.42|2.16|1.61|1.37|
|Duck V-T6 native|16.78|0.96|1.11|1.39|1.18|0.96|
|Duck P-T1 cursor|57.63|1.40|1.64|2.43|2.16|1.64|
|Duck P-T1 native|77.11|1.05|1.26|1.89|1.81|1.17|

At 32, excess growth over native in table order was +0.16, −0.07,
+0.77 and +0.54 times single-worker CPU. Cursor still used 23/133/23/140
ns vs native 28/254/23/146. Doubling workers on the same 16 cores
cost cursor 35–52%, native 25–62%. In three more rotations at eight cores,
remote allocation added 21/9/18/7% vs native 15/5/13/2%. Splitting
four cores per socket with local allocation cost 3/8/15/12% vs native
16/4/18/7%. No net gain from spreading memory traffic. Binding does
not move file cache. The machine exposes no bandwidth counters. Shared
load and different physical work preclude a causal bandwidth split or
extrapolation to the six-query replay average.

## Checks

Passed cursor suites (71 contracts), four generators × 2000, simulator
2000 per configurable host, 6250 generated executions, formats and tables
190, DataFusion 46 plus 160 integration tests, serial DuckDB 383 and
43 Loom tests with log checks. Existing ignores remain. Ohm fmt and
Clippy with CI flags and --no-deps passed for the requested packages.
DuckDB also passed with dependencies. Root dependency checking stops at
12 diagnostics in unchanged scandal/src/kernel/group_by. DuckDB skipped
generated-header formatting because clang-format was missing.

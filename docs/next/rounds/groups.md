# Local grouping

Each batch emits keys and mergeable states. The host merges repeated groups.

Integer fields used directly as keys take inclusive bounds from resident
zone tables. No predicate, new read or whole-zone selection is required.
Intersect overlapping bounds, carry them through cuts and take their union
when batches join. Missing coverage leaves the key alone. Preserve existing
array statistics and mark forwarded bounds inexact. Computed keys cannot
inherit their arguments’ ranges.

The kernel reads these statistics before reducing the batch. Small domains
use direct addressing, including mixed-radix integer tuples and null digits.
An impractically wide bound still allows a tighter local range. For a small
leading integer, compare the rest on every hit and retry with the full tuple
on conflict. Compact IDs limit scattered writes above 4,096 slots. Counts
need no ID vector. Compatible integer measures share a checked sum.

Dictionary codes address slots directly. String hashing uses lengths and
prefixes before comparing outlined bytes. The table stores a hash, ID and
population per entry. Keys are gathered from representative rows and
compacted before export so a small result releases large string buffers.

## Host study

Parquet, ten million ClickBench hits (shards 0–9, repacked as dq10 for
DuckDB), TPC-H SF1, eight threads or target partitions. C numbers start at
one in both hosts. The native suites example prints zero-based C numbers.
The harness is in /mnt/nvme/sn/bench/groups/hosts. Both kernels are linked
in each host, ecafc438 and 6235662e with the same host rules. Ohm
1.100.0-18, defaults disabled, release, LTO off, 16 codegen units.

[Matrix](groups.csv) compares always, never and the original rule on each kernel.
The always mode requests full grouping where supported. The never mode sends singletons.
`scan_groups=no` means the host retained aggregation, a control in all six modes.
[Pairs](groups-paired.csv) compare original and revised policies on the new kernel.
Each cell is the median of three runs through quiet.sh. Compare within a row
and file only. CPU is process ms for the whole query. Bytes count encoded scan
outputs before host conversion, counting shared backing again for each batch.

* C5, C9, C16–18 and C36 reward runs. On DataFusion C17 the rule took
  1,458 ms vs 1,920 always and 1,959 never. Q18 sent 97 vs 194 MB and saved 17% CPU.
* C31–33 usually favor streaming. On DuckDB C33 always fell from 443 to 280 MB
  but still took 6,133 vs 4,940 ms never. C34–35 halve DuckDB bytes at a CPU cost.
* Misses remain. Always wins DataFusion C37 and cuts C39 from 52/77 MB to
  1.85 MB in both hosts at similar CPU. DataFusion C40 trades 10% CPU for 271 MB.
* Paired sums of medians show level CPU (+0.1% DataFusion, +1.2% DuckDB),
  96/163 MB less output, mostly C22. DuckDB C34/35 cost 19/9% more for
  unchanged bytes. DataFusion C32 cost 10% more. No consistent CPU win.

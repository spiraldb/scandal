# Joined27

Started at efdb7c063. Merged joined22 b7699529a in 72569f3e6 and textkeys
669fb7d5c in ef168782e. Joined25 tip 5b3f7aeb1 was already an ancestor.
Kept the newer scoped readers, pin publication, shared store and resume types
where the earlier lint pass on textkeys overlapped. Kept the dictionary waits,
physical dictionary identity, ordered comparison counts and PLAIN decoding.

Gate logs, commands and timing records are in /mnt/nvme/sn/bench/joined27.
Ohm, six build jobs, CPUs 0–11, workspace defaults. Optimised generators use
fuzz with 16 codegen units and debug assertions. Seeds run in disjoint
processes. The Iceberg generator advances one continuous random stream.
Host aggregates count 40 inputs × 50 SQL comparisons each.

## Gate

Elapsed times include builds. Stages overlap. Eight workspace failures passed
in 11 targeted tests, including the new multi-input regression.

|Step|Result|Elapsed|
|---|---|---:|
|Merge|Clean after resolving textkeys conflicts|1m17s|
|Format|89 files formatted, check passed|14s + 6s check|
|Workspace Clippy|Pass after fixes|31s + 62s + 11s|
|DuckDB Clippy|Pass|77s|
|Workspace|2,486 passed initially, 8 repaired, 49 ignored|17m40s|
|Targeted retests|11 passed|2m44s|
|No default features|1,053 passed, 21 ignored|1m15s|
|DuckDB serial|400 passed, 3 ignored|7m23s|
|Doc tests|14 passed|13s|
|Loom and log checks|8 + 1 + 19 passed|4m24s|
|Replay|5 controls, 10 replays and 3 corpus records, both invalid inputs refused|5s|

* Clippy caught dictionary sum arguments, a manifest copy, a Boolean assertion
  and unchecked PLAIN test assumptions.
* A multi-input condition bought a dictionary on column 12 and reported against 4.
  Pricing and use now require the same unique physical column. The trial carries it.
* A dropped partition discarded part of a projected page. Multi-partition cuts now
  happen in the scan. Single partitions retain page-sized Arrow exports.
* A local limit on a single input partition caps the whole reduction. Preserve
  the tighter global guard requirement for multiple partitions.
* Check the actual footer suffix through shared cells and test that a useless
  Bloom filter is tried then skipped without prescribing a retry schedule.

## Optimised campaigns

|Step|Result|Build|Run|
|---|---|---:|---:|
|Workspace|31 generators, 121 parts passed|42m13s|7m42s|
|DuckDB aggregate|4 parts passed|11m19s|7s|
|Ignored mixed differential|2,000 each with and without pages|reused|3s|

All 32 regular campaigns covered 2,000 cases each. Both aggregate campaigns
passed 2,000 SQL comparisons over 40 seeds. The DuckDB workspace needed its
own fuzz profile. Final format and DuckDB lint checks passed in 6s and 69s.
Total elapsed from merge start through last test 62m30s. No query comparison.

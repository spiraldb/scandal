# Aggregate pushdown

Both hosts merge [scan partials](groups.md), including singleton groups.

## Expression and state contract
DataFusion binds the integer literal in 1 − discount as decimal(20,0).
Align it once to the subtraction scale. Preserve the result at each node,
including decimal(23,2) for that subtraction with a decimal(15,2) input.
DuckDB supplies its own bound result, including decimal(18,4) for a
product of two decimal(15,2) values that DataFusion widens to decimal(31,4).

Vortex f76caba Numeric requires identical operands and computes product
precision as 2p+1. Use it when both operands and the result agree.
Otherwise kernel/decimal.rs uses checked unscaled arithmetic at the host
scale. Decline rounding. SumV2 carries the sum, overflow and empty flags.
DataFusion consumes its own Arrow state type, DuckDB a nullable decimal
with 38 digits and the original scale. AVG adds a non-null count and
the host finishes the division. No change to the integer width policy.

DataFusion evaluates its physical minute functions in the scan. DuckDB
uses unzoned timestamp storage and floor division before the epoch.
Single-arm CASE with simple branches uses Vortex case_when.

## Plan audit, one-based queries

Both hosts push Q1, Q6, Q15 revenue and inner Q18, plus C19 and C43.
DuckDB now also pushes C40. All 43 ClickBench and 22 TPC-H results matched
native per host and format with the examples’ tie breakers and numeric
comparisons. Tests also require pushdown in the plan.

[Pairs](emit.csv) compare 83702c8f with this tree, eight threads, SF1 and 10M
hits, shards 0–9 for DataFusion Parquet, dq10 otherwise. Ohm 1.100.0-18,
defaults and LTO off, 16 codegen units. Counts first, then median process
CPU ms of three alternating runs in quiet.sh per pair. DataFusion reads
use /proc/self/io, DuckDB reads use scan requests. The harness and logs
are in /mnt/nvme/sn/bench/share/emit. Compare within rows only.
Q1 Parquet CPU rose 1,816 → 2,543 ms in DataFusion and 771 → 1,671 in
DuckDB despite much smaller partials. C19 saves DataFusion CPU but costs
DuckDB CPU. C43 costs both more. DuckDB C40 exports 724 vs 157 MB.

ClickBench C10 and C23 still mix DISTINCT with ordinary measures.
DataFusion needs mixed states and DuckDB splits the query into a join.
C29 needs regexp_replace and length. C20 and C24–27 have no aggregates.
DataFusion can fold C1 from exact statistics before scanning.

TPC-H Q15 MAX needs the inner revenue result. Both hosts need join-aware
rewrites for Q2–5, Q7–14, Q16, outer Q17–18, Q19, Q21 and outer Q22.
DataFusion also pushes the inner aggregates of Q17, Q20 and Q22.
DuckDB places joins below those aggregates.

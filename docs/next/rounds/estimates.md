# Scandal-owned filters in DuckDB 2.0

The scan removes its predicates at bind. DuckDB bindings reuse the estimate until the filters or input change.
Both DataFusion paths use the same estimator. Unknown selectivity is one fifth. No planning reads.
Integer, date and unscaled decimal intervals use uniform density. Literal membership deduplicates
keys and intersects other constraints. Across columns AND takes the smallest marginal and OR the
largest. A unique limiting conjunct retains its domain so OR can union disjoint arms.
UTF-8 bounds settle constants and exclusions. Only whole-input facts supply proofs, including
pinned footers and directory-wide Hive and filename zones. Replayed scans supply no proofs.
Stored and projected references bind separately. DuckDB keeps throwing CASE and FILTER conditions.

P = Parquet, V = Vortex. d = TPC-DS SF1, h = TPC-H SF1, x = TPC-DS SF10. DuckDB GET inputs
come from ExtractGetStats. Truth uses count(*) and count(distinct key) over the same static filters.
Geometric mean q-error floors each count at one. Wins count strictly lower errors against native.

| input | n | native | trunk | ours | wins | losses |
|---|---:|---:|---:|---:|---:|---:|
| P d+h+x rows |1552|2.803|1.742|1.617|374|92|
| P d+h+x keys |2602|4.433|2.167|2.005|634|58|
| V d+h rows |819|3.796|1.743|1.619|281|31|
| V d+h keys |1368|4.230|2.122|1.960|328|30|

[Original misses](data/estimates-misses.csv) marks rows with *. Of 112 in 77 scans, 78 remain in 54.
They comprise 38 skew/correlation, 12 string, 9 OR, 8 membership, 8 replay and 3 column comparisons.
Endpoints give no frequencies or joint distribution. GMT offset alone accounts for 24. Replayed
Q95 order keys need a pinned snapshot. DuckDB labels an explicit NDV as HLL. We give MIN_MAX
via bounds or CARDINALITY via estimated rows. Relabelling spans alone changes six Parquet trees
(d18/26/64/72 and x85/91). Q15 needs decimal bounds even with trunk GET figures.

[Plans](data/estimates-plans.csv) shows probe then build by table prefix, # for literals, 2* for
identical children. True inputs replay measured rows and exact key counts. Both formats agree
on all 121 SF1 trees. Of 341 plans, 33 change order or build and 13 change other operators.
116 P and 61 V trees differ from native. Ratios cover the 46 changes only, three 8-worker pairs
per reference in 400 ms slices. All answers agree. Raw plans, counts and pairs in bench/ownest.
Geometric mean CPU/wall is .888/.884 of trunk and .863/.939 of native. Wall includes time stopped.
Q15 sales prices peak at 297.83/299.97. Removing the impossible >500 arm puts dates first,
.67/.33 CPU vs trunk on P and .54 on V SF1. SF1 Q7/Q26 promotions estimate 296 vs 299 actual.
V Q37's 1.12 vs trunk is .96 over twelve pairs. Item rows are 72 vs 2 actual and 3600 on trunk.
T13 costs 1.32/1.23 vs trunk on P/V. Same orders-left tree. The span of 149999 customer keys
(actual 99995) lacks HLL weight, losing partial aggregation. V native gets it. Our CPU is 1.31× native.
Our missing evidence is a measured NDV. No other CPU loss above 10% vs trunk repeats.

Q72 costs 3.22/6.11× native on P and 2.50× on V. Ours right on filtered date keys (364 vs 365).
DuckDB assumes uniform calendar overlap. Joining inventory to both dates by week yields
16.425M/186.15M vs .410M/4.643M estimated. Native joins dates to sales first. Truth keeps the loss.
A measured inventory date NDV alone (261 vs span 1821) changes both trees, .33 CPU at SF1.
The label drives this. A measured 53 weeks in the filtered year also changes both trees.
V Q88 costs 1.78×. Ours right on join order even with truth. Time first gives 54,021 sales vs
731,959 for households in arm one. Household rows 2160 vs 1920, time 3600 vs 1800. DuckDB costs
each arm independently. Native joins households first, sharing one CTE. Replaying its inputs
reads 5.8 vs 41.7 MB at .57 CPU. No single true row or key count tested recovers sharing.
P Q45 costs 1.38×. Ours wrong on year AND quarter (364 vs 91), despite ten item keys exactly.
Replaying 91 rows and inferred keys defers addresses and costs .73 CPU. Q45 and x72 are separate controls.
Other unchanged plans above 1.2× in bench/summary were not retimed. P Q62/Q86 match with
correct 366 date rows. P Q93 also matches. Reason rows are 7 vs 1. V Q29 joins returns to items
before sales instead of catalog sales first. Ours wrong on dates (364 vs 30 and 122).

DuckDB passes 336 parallel and 97 serial tests and 2160 generated comparisons. A wider check
of 108000 comparisons finds 37 DECIMAL(38) sum/average overflow disagreements, all reproduced
on trunk. Native alone errors 33 times and Scandal alone four. See bench/ownest/verify.

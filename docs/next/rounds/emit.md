# Aggregate pushdown

The scan emits mergeable partials. Hosts merge even singleton groups.
Each batch decides independently, without a trial. It uses a fitting
dictionary or small known integer domain directly. Clustered keys use runs
when at least half the rows collapse. Scattered tuples stream, including
those with measures. Single integers can still use direct slots or hashing.
String DISTINCT and extrema use hashing. Compact grouped strings including
MIN/MAX. Run and hash count-only outputs that fail to shrink revert to rows.
C8 fell from 316/481 KB to 1.4/1.2 KB and C22 from 99/160 MB to about 7 KB
in DataFusion/DuckDB. See [measurements](groups.md) for tradeoffs.

## Parquet plan audit, one-based queries

Both hosts matched native on 43 ClickBench and 22 TPC-H queries each using
suite tie breakers for LIMIT and the examples’ numeric comparisons.
DataFusion now accepts mixed and wider tuples. C17/18 had an integer-only
tuple gate. At eight partitions Next replaces Partial below repartition and
FinalPartitioned. Top-N hints can be dropped because the host checks them.
Unordered C18 also had a fetched coalescer blocking descent. A limit above
final groups is safe. Both original SQL plans now show emit=group_by.
DuckDB follows stable projections and accepts multi-key dedup, SUM and AVG.

ClickBench pushes all aggregates except these cases. C20 and C24–27 have none.
* DataFusion folds C1 COUNT(*) to exact statistics before the scan.
* Both miss C10 SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) and C23
  MIN(URL), MIN(Title), COUNT(*) mixed with COUNT(DISTINCT UserID) in each.
  DataFusion lacks grouped mixed DISTINCT states. DuckDB splits into CTE
  consumers and a join. Both could group by the extra UserID with existing
  states given an earlier rewrite and host recombination preserving nulls.
* Both lack key conversion for C19 minute extraction and C43 minute truncation
  with COUNT(*), and C29 regexp_replace with AVG(octet_length(Referer)),
  COUNT(*) and MIN(Referer). DuckDB also misses C40 COUNT(*) on a CASE key.

TPC-H pushes only DataFusion Q6 SUM(price × discount), inner Q17 AVG(quantity),
Q18/Q20 SUM(quantity) and Q22 AVG(balance). DuckDB lacks decimal sum states
for Q6/Q18, decorrelates Q17/Q20 through joins and uses a prefix mark join
below Q22 AVG. Both miss Q1 SUM(quantity, base, discounted, charge),
AVG(quantity, price, discount), COUNT(*) and Q15 SUM(discounted price).
DataFusion cannot translate price × (1 − discount) in the bundle. DuckDB
also needs decimal arithmetic and states. Q15 MAX(revenue) needs that result.

Both need join-aware rewrites preserving multiplicity and unmatched rows for
Q2 MIN(cost), Q3/5/7/10/19 SUM(discounted price), Q4 COUNT(orders), Q8 SUM(Brazil
and total volume), Q9 SUM(profit), Q11 both SUM(stock value), Q12 SUM(high/low),
Q13 COUNT(order key) then COUNT(customers), Q14 SUM(promo and total revenue),
Q16 COUNT(DISTINCT supplier), outer Q17 SUM(price), outer Q18 SUM(quantity),
Q21 COUNT(waiting orders) and outer Q22 COUNT(*) and SUM(balance).

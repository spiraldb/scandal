# Join domains

A scan has an input population and an output population. The same distinction
applies to non-null keys. A distinct count covering the column is a measurement.
Scandal adds measured counts across zones only when bounds prove that
their domains are disjoint. Deletes can remove the last copy of a key,
so physical counts on a snapshot with deletes are estimates.
A discrete range narrow enough to fit in the non-null population suggests a
dense domain. A wider range supplies no estimate of distinct keys. Even a
range that fits may contain gaps. The estimate proves neither uniqueness nor
the presence of any particular key.

For a lazy directory the schema file samples the table. Add the distances
between the endpoints of its row groups. If that sum exceeds the distance
between the outermost endpoints, some group ranges overlap in their interior.
Scandal estimates a recurring domain from the envelope, subject to the table
population check. Runs that only meet at their boundaries contribute no
overlap. For a varying range without that overlap, Scandal extrapolates
the span across files only if the groups can populate it. Each group can
supply at most its width or its non-null row count, whichever is smaller.
Scandal declines the sample if a group starts beyond a gap in the range
seen so far. A single group cannot distinguish the two patterns.

The sample supplies no table extrema or null counts and cannot prune.
Recurring ranges can drift across files and ordered runs may repeat.
Both effects limit the estimate. Planning requests no additional metadata.

The scan normalizes its predicates once. On the key itself, disjoint selected
intervals restrict the domain, including unions of equalities. Null membership
adds rows but no keys. Other predicates and LIMIT cap the number of keys by
the output population.

## Host interfaces

DuckDB needs the input domain beside the filtered row estimate. In
[1.5.2](https://github.com/duckdb/duckdb/blob/v1.5.2/src/optimizer/join_order/relation_statistics_helper.cpp)
an absent count falls back to the scan population. The
[2.0.0 scan estimator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/relation_statistics/relation_statistics_scan.cpp)
also infers a range width capped at that population. An absorbed predicate
has already reduced the population. The statistics callback therefore exports
the input key count independently. DuckDB classifies positive counts as HLL
estimates and takes their maximum within an equality class. It cannot carry
a separate confidence label. Zero means unknown.

DataFusion takes the output key count in ColumnStatistics. Inference carries
Inexact precision. On an inner equality join the denominator is the larger
key count, with the non-null population as fallback. The build decision
compares bytes when both sides have them, then rows. A severe underestimate
of a join can put the full join on the build side of a semi join.

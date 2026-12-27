# TPC-H and ClickBench at eight workers

Before changes, DataFusion T17 used the same joins as current Scandal.
A pushed grouping lost the part join filter. The second Vortex lineitem
scan handed on 5.91 million partials. Current Scandal left that grouping
upstairs and handed on 6,090 rows for 204 keys. T20 lost a filter too.
A live necessary condition on grouping keys can reject whole groups,
provided the consumer still checks it. A condition on measures cannot.

T10 differed earlier. DataFusion built on 150,000 customers instead of
57,069 orders. DuckDB kept the same join order.

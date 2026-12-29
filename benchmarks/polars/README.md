# Polars comparison

Install [the package](../../python/scandal) and prepare the [TPC-H SF10 layout](../README.md)
with `parquet/00/lineitem.parquet` and its peers. From this directory run

```sh
export POLARS_MAX_THREADS=8
taskset -c 0-7 python compare.py data --readers native,parquet --rounds 2
```

[compare.py](compare.py) times construction through collection of the
[LazyFrames](queries.py), alternating order by query, engine and round.
Plain outputs match exactly in order. Query checks compare names, types
and all rows including duplicates, ignoring order with absolute and
relative float tolerances of 1e-9.

The `native` arm uses Polars Parquet. The `parquet` arm uses
`scandal.collect(lf, engine=engine)`, as do the Vortex and Lance arms.
Include `plain` to measure the ScanDAL Parquet IO plugin with ordinary
`lf.collect(engine=engine)` in the same process.

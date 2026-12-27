# Iceberg position deletes

The directory holds one index cell per delete file. Its dependencies are
the ordinary Parquet plan, refinements and zone tables for file_path and
pos. A flag leaf asks for the pages whose delete-file row intervals overlap
and whose bounds admit a requested path and live data row. Missing bounds
keep candidates. A chunk without page refinement is one unit.

Scope holds the discovered cells through the directory's lifetime. Scan
order cannot identify a last user across late gathers. There is no eviction
or final-file release. Bank peaks omit retained scan cells. A footer suffix
and joined reads can include bytes of pages never decoded.

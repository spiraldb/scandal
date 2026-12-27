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

An unrestricted scan asks for all contributing pages together, reducing
132 delete reads per full scan to 3. Equal path bounds without nulls can
supply the name. A filtered scan, limit or gather keeps the narrower request.

## Work

One worker, 64 MiB, in-memory host, projected x. The ignored position_work
fixture has 1,000,549,079 data bytes in 1,000 equal groups and 10,275,593
delete bytes, every hundredth row. x < 125000 keeps one group's pages.
The old Iceberg binding from a4d339acb and the new one ran on the same
engine in one Ohm release binary under quiet.sh. CPU is the median of
three thread schedstat deltas. Heap is peak live Rust allocation above
the fixture in a separate metered pass. Both peaks are decimal MB.

| Scan | Reads | Bytes | CPU ms | Bank peak | Heap peak |
|---|---:|---:|---:|---:|---:|
| Filter old | 4 | 11,408,778 | 156 | 20.6 | 36.0 |
| Filter new | 6 | 2,285,784 | 18 | 3.2 | 8.5 |
| Full old | 1,003 | 1,010,568,618 | 683 | 20.6 | 35.8 |
| Full new | 1,005 | 1,010,628,567 | 665 | 27.0 | 48.4 |

Full CPU tied within noise. Footer, pages and dictionary cost two extra
requests and 59,949 more bytes. Retaining pages alongside the result costs
heap. Remote latency was not measured. Both variants returned 123,750 and
123,750,000 rows respectively for filter and full scan.

Scan and gather each read one small delete file once for 1,000 files.
The separate two-page probe counted two decodes per engine at 64 KiB.
Coverage includes 32 overlapping sources, an unreadable page needed only
by some requests, source comparisons and 2,000 generated snapshots.

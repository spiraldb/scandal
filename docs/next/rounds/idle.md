# Eight workers, 100 files

At 52273580 both hosts open the handles in a loop, then demand a single
cell over **all** footers. In seam/load.rs helpers fetch spans while
one caller runs the parsers. No scan worker exists yet. On C2 the first
engine reached its first worker step at 139/80 ms on DataFusion and
90/52 on DuckDB (Parquet/Vortex). Parsing through file plan alone took
99/53 and 69/32 ms. The column visits and decodes then ran on eight
threads. Measured scan lock waits above 0.5 μs summed to 1–4 worker-ms.
After the first step the eight workers together spent 7/37 and 5/4 ms
between Idle and re-entry. Process setup is outside both timers. DuckDB
even parsed all 100 at view registration before timing and repeated
92/90 in the query. Its cache charged each file for the whole bind.

Both hosts now keep the first plan for its schema. The existing Directory
gives the remaining footer cells to the scan's normal lookahead. Handles
and snapshot checks stay eager. Later schema errors surface on refinement.
DataFusion withholds exact multi-file statistics, DuckDB estimates from
the first file. A limited reduction counts input rows across directory
gaps. Only a known dense prefix can turn an offset into an address.

The cursor branch at 3f1e6de5 shares these binds and formats. Its
device/mod.rs Describe passes a child directly to cursor/pages.rs
columns_of, which handles Struct and Concat only. It needs to resolve
Unopened before that visit. No cursor or scheduler changes here.

[Earlier single-file study](idle-single.md)

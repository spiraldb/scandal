# Table scans in DataFusion

TPC-H SF1, eight workers. The Iceberg snapshot references the same Parquet files
as the plain scan. The position file and Puffin blob each remove positions
99, 199, … from lineitem (60,012 rows). Lance v2.1 uses the same input order.
The lookup asks for all fields of order 32.

The benchmark binds table plans to NextTable with a temporary local file list.
The public adapter opens plain Parquet or Vortex. Lance's own provider uses
DataFusion 54, the other arms use 56. Fixtures and driver live under
`/mnt/nvme/sn/bench/tables`.

Finding 16 is partly applicable. Iceberg builds lazy groups after footer binding
even though their row ends are known. Its directory above them still has holes.
Lance fragment plans can wrap deletes and own footer dependencies, so replacing
every lazy child by a group would lose information. None of the six queries
is an unfiltered count or a plain LIMIT that can stop on a dense prefix.

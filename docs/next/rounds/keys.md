# Ordered lookup

Each condition snapshot sorts its non-null keys once. Interval proofs search
that order and keep the overlapping slice for child intervals. Each conjunct
remembers which tables it has answered. An arriving table adds one proof.
Changing a live bound leaves the other conjuncts alone.

DataFusion sends literal IN lists, including snapshots of live lists. Its
opaque hash join filter retains the host table. DuckDB supplies IN and NOT IN
expressions, table filters and dynamic comparisons. Both adapters sort packed
integers before building the literal. The index clause and exact hash are lazy.

Parquet sorting columns describe one row group and stop at a missing prefix.
An exact Vortex sorted statistic describes a file column. The DuckDB metadata
we read has no physical order declaration. Without one the scan checks the
decoded run. Trusted order allows galloping past zone ends. Integer and byte
runs merge or gallop using measured worker cost. Dictionaries, incompatible
orders and unsupported types keep ordinary membership.

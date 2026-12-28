# Joined33

One traversal tests resident bounds before opening fields. It reuses the
cells, preserving coordinates across rejected groups. Making a required
field nullable for the directory preserves its page evidence because every
row in that file stays valid. Both hosts test 8,192 values in the EXPLAIN
fixture. Independent files can fill the first exposed trip while filter
survival is unknown.

Gather loans keep both byte views through Scope. Store takes the uncharged
view, and the last scan owner returns credit. Exposure rings a seat even
outside the window. CPU completion, reader pulls including empty pulls,
landings and refunds reconsider waiting gates. A gate blocked on capacity
subscribes under the bank's refund handshake. Open descriptors pin snapshots.
Replacing a path does not change those snapshots. In-place mutation is unsupported.

## Paired checks

Eight workers against joined32, CPU / wall. Three pairs, eleven on a loss
above 3% (*). Wall varied widely. The initial losses did not repeat.

| Query | DuckDB | DataFusion |
|---|---:|---:|
| Vortex T3 | .968 / .623 | .990 / .964* |
| T9 | .970 / 1.011 | .985 / .991 |
| T20 | .980 / .655 | .999 / 1.007* |
| C6 | .733 / 1.021 | .761 / .997 |
| Parquet C21 | .977 / .992 | .993 / .997* |
| C23 | .983 / .990* | .986 / 1.023 |
| C42 | 1.008 / .965* | .982 / 1.025 |
| SF10 Q7 | .577 / .682 | 1.015 / 1.006 |
| Iceberg T1 | | 1.006 / 1.004 |
| k1 | | .992 / .997 |

Q7 uses the five SF10 tables aliased to the DuckDB harness's built-in
names. Both Q7 answers match the stored results. k1 selects key 357166
and all three fields from 32 Parquet files through DataFusion.
Iceberg T1 uses the same snapshot plan with immutable path revisions on
both builds. All paired answers agree. The 14 suite answers, Q7 and T1
also match their references.

Both release examples, targeted Clippy and host, scan, format and estimate
tests passed. Scan and Gather each ran 2,000 seeds. All 20 core Loom
models passed. Run DuckDB counter tests serially.

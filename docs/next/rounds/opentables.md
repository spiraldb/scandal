# Opening a table by address

Both hosts bind next_iceberg(path) from v2 or v3 metadata and the selected schema.
DataFusion accepts a second integer ID or string ref, or 'timestamp', epoch_ms.
DuckDB accepts one named snapshot_id, ref or timestamp (epoch ms).
Directory selection uses metadata/version-hint.text if present, otherwise the
highest unique numeric Hadoop or UUID metadata version. Supply the JSON URL
when a listing can include uncommitted versions. No catalog lookup.

Neither host needs a live count. DuckDB takes an estimate at bind. At DataFusion
physical planning or DuckDB global init, Load resolves the list, then requests
surviving manifests together. Partition summaries use ordinary condition proofs.
The fixture exposes zero reads for part=8
and two outstanding for part=7. The selected plan owns data and delete recipes.

For optimized DataFusion measurements see [Iceberg](iceberg2.md).
The same queries with every hundredth row removed matched current Scandal's
Puffin result for both Puffin and Parquet position deletes. The earlier schema
of the two-snapshot fixture matched current Scandal. Both hosts checked the
new snapshot against explicit expected rows including the partition and default.

Lance dataset linkage stops at lance-table 14.0.3 and lance-file, which pull
Arrow 58.4.2 alongside the extension's Arrow 60.2.0.

# Position lookups with one price

Take uses Scan's physical positions, Gather's scatter and the same pinned files.
SQL exposes an address only on request. Keys use equality or IN on Scan.
DataFusion hands a bare inner address equality to PositionGather. DuckDB
Take keeps the previous input while it announces the next. A missing ordinal
is a gap or delete. Each client can borrow for its own delivery head.
Each live Gather block counts once toward the shared wait even when parked.
Epochs reuse complete aligned columns. Refinement goes through finish.rs.
The earlier lookups2 run found unchanged remote key bytes and waits,
including one wait for unsorted Parquet and Vortex. Raw runs in bench/take4.

## Review of cecf697e5

1. DuckDB returns the live count across the ABI. Input-only projections leave the payload untouched.
2. Open, deletes and splits give away their hits before routing. No retry can replay an exclusion or a child.
   Joined37 can replay all three but rejects out-of-range opens before excluding anything.
   Generated cancellation inside a failing child ran it twice before the fix and once after.
3. Discard the failed speculative attempt's missing reads. The flags test saw offset 0 instead of 2,000,000.
4. Sort cached ranges by end for partition_point. A nested interval may still cause a safe miss.
5. Both hosts encode the path, table arguments and revision together. Empty Iceberg keeps the metadata pin.
   An empty Avro manifest list gave identical 328-byte tokens in both hosts.
   DuckDB keeps connection identity in cache keys only. Regenerate saved DuckDB tokens from earlier builds.
6. Leave the sign check on gain in price.rs and keep reading ahead unchanged.
7. Private translate, separate Take and revision states, direct registration and string return, no empty cache lock.

## Net lines over joined37 (27cce9193)

Count under crates including bindings. Tests include inline tests. Take at 2bad4a98f added 2,151 overall.

| Crate | Implementation | Tests | Examples |
|---|---:|---:|---:|
| scandal-next | +242 | +106 | 0 |
| scandal-next-core | −20 | +15 | 0 |
| scandal-next-datafusion | +600 | +349 | +35 |
| scandal-duckdb-adapter | +541 | −13 | 0 |
| scandal-duckdb | 0 | +147 | 0 |
| Total | +1,363 | +604 | +35 |

## Gate and comparison

Ohm, up to twelve build jobs. Workspace 2,628, no-default 1,060, DuckDB 335 parallel and 75 serial,
15 doc tests and all 29 Loom models passed. Both Clippies and both format checks passed.
35 generators ×2,000 (host aggregates 40 seeds ×50), both mixed modes ×2,000,
parking and paused client ×50,000 passed. After sharing revision encoding, 339 Scan,
Gather and DataFusion tests and seven DuckDB tests passed again on the changed paths.

Open plans, 512 shuffled batches of 1,024, eight announced. Three alternating runs.
Medians below are joined37 / take4. Local rounds count completions. Remote is 30 ms, 100 MiB/s.

| Epoch | Local ms | MB | Reads | Remote ms | MB | Reads | Waits |
|---|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 273/199 | 1.10 | 64 | 286/223 | 1.10 | 64 | 2 |
| Vortex | 261/194 | 3.90 | 96 | 291/225 | 3.90 | 96 | 1 |
| Lance | 4155/3422 | 11.06/11.11 | 1138/1250 | 4730/4080 | 12.90/12.85 | 508/623 | 11 |
Lance used more requests. One remote run took 17 waits. All 36 epoch outputs matched in order.

Oneall, eight workers. All 260 hashes match joined37 and the stored answers.
Geometric means vs joined37 are CPU 1.010, wall 1.012, reads 1.006 and bytes 0.9995.

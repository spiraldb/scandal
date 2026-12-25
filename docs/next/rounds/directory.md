# Directories: rows as addresses (decision 7 of T8)

## Does `RowSet` cost by ranges or by span?

By ranges. `row_sets_cost_by_ranges_and_not_by_span` in `crates/scandal-next/tests/addresses.rs` builds sets over 200 files as ranges, as few points and as many points, once with the files 2^23 rows apart and once 2^40. It runs union, difference, intersection, shift, mask and intersect by rank on every pair of representations and compares bytes allocated.
At 2^40 each operation allocates 1.00 to 1.39 times what it does at 2^23.

## What there is

- `Directory` in `plan.rs`: `plan(dtype, files)` is a Concat with one unopened child per file, 2^40 addresses each. `Directory::lazy` builds footer cells through `Children` as files are visited. `row_ends` gives the ends for a table of file statistics, and `locate(address)` gives the file and the row in it.
- An unopened node above the struct level may turn out to have fewer rows than it claimed. `region` then clips its rows to what the file has. Below a struct, counts must match exactly, because columns share them. The refined type must equal the declared one.
- The ledger counts decisions on surviving candidates still needing the condition. Structs and columns have exact counts. Above them an unopened node or a Concat may include unused addresses, so its evidence prunes without contributing row weights.

## Results

All of these passed unless stated.

| Check | Result |
|---|---|
| Oracle, simulated | 10,000 of 10,000 |
| Oracle, threads | 10,000 of 10,000. The counter for metadata parsed twice is not zero in 2,590 cases; the base branch was not measured, so whether directories change that is unknown |
| Parquet differential | 150 directories of files with different row counts, and the single-file cases |
| Vortex differential | 2 of 2 |
| `scandal-next` unit tests | 34 of 36. `a_chunk_that_describes_itself` is the known failure. `deletes_of_a_large_file_cost_the_same_per_row` measures wall time, failed once (1.55, limit 1.4) at a load above 60, and passed 6 of 6 alone |

One case in four of the oracle has up to 40 files, with empty files, deletes and failing footers among them.

### Ordered LIMIT 10 over 1,000 simulated files

| Filter | Workers | Lookahead | Footers | Reads |
|---|---|---|---|---|
| none | 1 | either | 1 | 2 |
| none | 8 | `Fixed(0)` | 1 | 2 |
| none | 8 | `Adaptive` | 8 | 9 to 11 |
| 1 row in 1,000 | 1 or 8 | `Fixed(0)` | 71 (what the answer needs) | 125 |
| 1 row in 1,000 | 1 or 8 | `Adaptive` | 72 to 79 | 125 to 155 |

### 100,000 files

The original 2.7 MB figure omitted the directory. With eager footer cells, construction took 22,400,368 bytes and an unfiltered full scan added 2,785,972 bytes for a **25,186,340-byte peak**. Ordered LIMIT 1 still peaked at 22,415,424 bytes.

With lazy cells, `FILES=100000` in the release addresses test gave these allocation counts in bytes. The scan column includes query setup and measures the increase above live storage at the end of construction. Construction temporaries such as catalog zones can already be gone then, so the combined peak is measured directly.

| Scan | Construction peak | Scan increase | Combined peak |
|---|---:|---:|---:|
| Ordered LIMIT 1 | 800,424 | 15,680 | 816,104 |
| Full, either order | 800,424 | 473,572 | 1,273,996 |
| Unmet LIMIT, either order | 800,424 | 483,813 | 1,284,237 |
| File statistics, half matching | 31,202,264 | 22,430,660 | 31,202,264 |

LIMIT 1 built three cells and issued four reads. Row ends still take eight bytes per file.

### ClickBench, 100 Parquet files

`cargo run --example directory -- /mnt/nvme/clickbench_partitioned/parquet --workers N`. Reads are of 512 KB to 1 MB for each footer. The type comes from the first footer, read outside these counts.

| Filter | LIMIT | Workers | Footers | Reads | Bytes |
|---|---|---|---|---|---|
| none | 10 | 1 | 1 | 2 | 651,063 |
| none | 10 | 8 | 4 | 5 | 2,223,927 |
| CounterID = 62 | 10 | 1 | 1 | 4 | 1,437,905 |
| CounterID = 62, ordered | 10 | 8 | 4 | 9 | 3,937,735 |
| CounterID = 62, unordered | 10 | 8 | 4 | 6 | 3,024,118 |
| CounterID = 62 | none | 1 or 8 | 100 | 121 | 78,512,201 |
| UserID = one user, 3 rows in all | 10 | 1 or 8 | 100 | 696 | 236,831,052 |
| URL like google | 10 | 1 | 1 | 8 | 4,710,049 |
| URL like google, ordered | 10 | 8 | 8 | 19 | 19,380,433 |
| URL like google, unordered | 10 | 8 | 8 | 13 | 16,166,659 |
| URL like google | none | 1 | 100 | 1,718 | 2,315,906,926 |

With 8 workers and a limit, most of the extra bytes are lookahead that goes unused (1.0 to 9.6 MB).

## Limits

- Every file must have exactly the declared type. There is no schema evolution, so a missing or widened column is an error.
- A filter that no file statistics can answer opens every footer. For CounterID = 62 without a limit, footers are 90% of the bytes. `Evidence::Zones` over `Directory::row_ends` avoids that when a catalog has statistics.
- A dynamic condition that tightens is checked again against the whole table of file statistics, which costs in proportion to the number of files for each change. This follows from the code and was not measured.
- Row counts on ClickBench were not compared with another engine.
- Not run: the Loom models and the lookahead study.

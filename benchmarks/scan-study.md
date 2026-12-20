# Reproduce the scan studies

The [study index](../docs/benchmarks.html) combines the [standard SQL, storage and taxi runs](README.md)
with the experiments below. The [manifest](../docs/measurements/xeon-badb4406-studies/manifest.json)
records the base revision, executable hashes, CPU sets and available fixture hashes.
The source includes benchmark changes on top of `badb4406`. The measurements used one
Xeon development machine. Builds and other benchmarks overlapped parts of the campaign.
CPU affinity limits interference but leaves shared memory bandwidth, caches and storage.
Treat small differences as uncertain. For a replication, use an idle machine and pick
physical cores available on that machine.

The standard runner used five iterations for SQL on CPUs 0–7 and for simulated storage
on CPUs 8–15. For taxi we used ten iterations on CPUs 8–15 and dropped the first.
We repeated the storage and taxi runs after builds on those cores finished and used
the repeats. The full ClickBench run overlapped work on the other CPU set.

## One table in two formats

Run from the repository root on Linux with Ohm installed. Leave the input directory
empty. The first example writes the files and the second reuses them.

```sh
set -eu
export RUSTUP_TOOLCHAIN=ohm
export CARGO_PROFILE_SAMPLY_CODEGEN_UNITS=16
export CARGO_PROFILE_SAMPLY_DEBUG=false
export CARGO_PROFILE_SAMPLY_INCREMENTAL=false
export VORTEX_SCAN=v1
dest=$(mktemp -d)
echo "$dest"
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    -p scandal-bench --features taxi-s3 --example scan_study
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    --manifest-path crates/scandal-duckdb/Cargo.toml --example scan_study_duck
taskset -c 0-3 target/samply/examples/scan_study "$dest/inputs" \
    > "$dest/datafusion.csv" 2> "$dest/datafusion.txt"
taskset -c 0-3 crates/scandal-duckdb/target/samply/examples/scan_study_duck "$dest/inputs" \
    > "$dest/duckdb.csv" 2> "$dest/duckdb.txt"
```

The [generator](../crates/scandal-bench/examples/scan_study/fixture.rs) writes 524,288 rows
of eight 64-bit integers. Payload is ID modulo 10,007. Parquet row groups hold at most
32,768 rows. ID order puts the first 8,192 IDs together. Transposing the same IDs
into 64 columns puts a match in every 64th position. Reordering can also change compression.

* [DataFusion](../crates/scandal-bench/examples/scan_study/main.rs) rotates reader order
  across nine rounds. Each session runs one query twice. Setup includes session creation
  and registration. Both CSV rows carry the same setup value. Planning, first nonempty
  batch and completion are cumulative from SQL submission. Validation follows collection.
  It checks every projected integer, the set of IDs or the aggregate.
* [DuckDB](../crates/scandal-duckdb/examples/scan_study_duck.rs) runs only the sum.
  It keeps one database per reader and drops round zero from the medians.
  Both hosts check the sum and assert that the enabled plan moved the aggregate into
  the scan. For this query the CSV reader `pushdown` is the main Scandal result.
  The `scandal` control omits the aggregate rule in DataFusion or the optimizer
  extension in DuckDB. Keep regressions visible when refreshing these results.
* The simulated store delays requests by 5 ms and shares 100 MiB/s across reads with
  a 512 KiB burst. The four-request cap applies at the store. Removing it leaves the
  reader's own concurrency limits in place. Counters reset between queries. They exclude
  setup and measure logical requests. Local runs bypass the counters.
* For the directory test the host uses exact or conservative lower bounds to choose
  files before registration. The 32 smaller files add a nullable column outside the
  projection. This tests the cost of extra candidates. It does not time catalog access,
  reading evolved fields or discovering files.

## Position deletes

In the same shell, use the [delete benchmark](../crates/scandal-bench/benches/iceberg_deletes_bench.rs)
to compare contiguous and alternating positions. Each pair has its own surviving IDs.
The harness checks their count and sum between readers. It prints five measured times
per cell and counters from the final trial.

```sh
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    -p scandal-bench --features taxi-s3 --bench iceberg_deletes_bench \
    --message-format=json-render-diagnostics > "$dest/build.jsonl"
bench=$(python3 -c 'import json, sys
print(next(r["executable"] for r in map(json.loads, sys.stdin)
           if r.get("executable") and r["target"]["name"] == "iceberg_deletes_bench"))' < "$dest/build.jsonl")
taskset -c 0-3 "$bench" \
    --iters 5 --stores nvme --compare-layouts > "$dest/deletes.txt"
```

## Lance, Iceberg and the full ClickBench dataset

Reuse the environment and output directory above. The [Lance harness](../crates/scandal-lance-bench/README.md)
uses its default thread settings. For Iceberg, first follow the [Python and extension setup](iceberg.md)
and build the Apache Iceberg worker there with the listed dev profile settings.
Use the optimized Scandal worker below.

```sh
cargo +ohm -Zohm-defaults=no build --locked --profile samply -p scandal-lance-bench
for size in 1000000 125000
do
    taskset -c 0-7 target/samply/scandal-lance-bench 1000000 5 "$size" > "$dest/lance-$size.csv"
done
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    -p scandal-datafusion --features iceberg --example iceberg_bench
taskset -c 8-11 python benchmarks/iceberg.py --worker target/samply/examples/iceberg_bench \
    --plans > "$dest/iceberg.csv" 2> "$dest/iceberg-plans.txt"
```

For [43 ClickBench queries](sql/clickbench_queries.sql), point `CLICKBENCH_DATA_DIR`
at a local copy of the partitioned hits dataset. We used 100 files each under
`parquet/hits_*.parquet` and `vortex-file-compressed/hits_*.vortex`. The examples
run the readers in fixed order and report the median of three timed executions after
warmup. Matching row counts alone cannot establish correct values.

```sh
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    -p scandal-bench --features taxi-s3 --example clickbench_43q
cargo +ohm -Zohm-defaults=no build --locked --profile samply \
    --manifest-path crates/scandal-duckdb/Cargo.toml --example duckdb_clickbench_43q
taskset -c 0-7 target/samply/examples/clickbench_43q --partitions 8 --iters 3 \
    > "$dest/clickbench_43q_df.txt"
taskset -c 0-7 crates/scandal-duckdb/target/samply/examples/duckdb_clickbench_43q \
    --threads 8 --iters 3 > "$dest/clickbench_43q_duck.txt"
```

## Updating the pages

Keep each set of raw files together under a fresh `docs/measurements/` directory.
Record the run conditions, binary and file hashes in its manifest. Update `RUN` in
[experiments.py](experiments.py), review every finding against the new samples and
refresh build labels and links. The standard runner's `publish` command selects only
its own suites. Run `python3 benchmarks/bench.py render`, then `render --check` and
`python3 -m unittest discover -s benchmarks` before committing.

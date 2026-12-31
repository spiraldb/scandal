# Iceblood host prototype

This adapter targets a clean Iceblood 0.4.2 source tree and local Parquet files on Linux. The host supplies one synchronous reader per file and shares the session and memory budget across workers. It constructs ScanDAL C requests with Vortex expressions, including a live text cutoff. The Rust code in `scandal-iceblood` owns the protobufs and consumes wide scalar results. The C vector exporter supplies string, dictionary, signed integer and unsigned count buffers. Iceblood retains the final sort, group merge and any residual checks. The vector interface currently requires non-null inputs.

## Build and verify

Set `IB_SOURCE` to the unmodified source directory, `IB_NATIVE` to its release binary, `IB_WORK` to a fresh absolute path and `HITS` to the directory containing `parquet/hits_0.parquet` through `parquet/hits_99.parquet`. Install the compatible Blood compiler on PATH. From the ScanDAL workspace root run the following commands with the configured Rust toolchain.

```sh
cargo +ohm build --release --locked -p scandal-iceblood
adapter=crates/scandal-c/iceblood
"$adapter/prepare.sh" "$IB_SOURCE" "$IB_WORK" target/release/libscandal_iceblood.so
(cd "$IB_WORK" && blood pkg fetch && blood build iceblood.main --release --symbols -o iceblood-scandal)
export LD_LIBRARY_PATH="$IB_WORK/pkg/objstore/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
python3 -B "$adapter/check.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$HITS" --workers 8 --full
python3 -B "$adapter/measure.py" "$IB_NATIVE" "$IB_WORK/iceblood-scandal" "$HITS" results.csv --workers 8
```

The correctness check compares CLI output byte for byte and inspects trace counters. Iceblood can finish C0 and C6 from metadata. Both commands use the same SQL translation for byte length. The timing command disables tracing, alternates which engine runs first, records engine time and process CPU time, and checks output digests. A first pair differing by more than 10% gets two further pairs. Use the median per engine per query. The compiler flag samples process names at each end of a run and can miss short builds.

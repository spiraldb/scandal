#!/usr/bin/env bash
# Verify the standalone consumer and exercise its C registration entry point on Linux.
set -euo pipefail
cd crates/scandal-duckdb
tree=$(cargo tree --color never --locked -p scandal-duckdb-consumer -e normal --prefix none)
if grep -E '^(scandal-(formats|parquet|vortex|iceberg|lance-file|lance-table|duckdb-format|arrow|tablet|toy|delta|duckdb)|parquet|vortex-(file|cloud)) ' <<< "$tree"; then
    echo "The generic DuckDB adapter pulled in a bundled reader" >&2
    exit 1
fi
cargo test --profile ci --locked -p scandal-duckdb-consumer
cargo build --profile ci --locked -p scandal-duckdb-consumer --example sequence_plugin
target=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import sys, json; print(json.load(sys.stdin)["target_directory"])')
python3 consumer/tests/load_plugin.py "$target/ci/examples/libsequence_plugin.so"

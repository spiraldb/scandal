#!/usr/bin/env bash
# Run from the workspace root to check downstream feature resolution in isolation.
set -euo pipefail
tree=$(cargo tree --color never --locked -p scandal-datafusion-consumer -e normal --prefix none)
if grep -E '^(scandal-(parquet|vortex|iceberg|duckdb-format|datafusion)|parquet|datafusion-datasource-parquet|vortex-(file|datafusion)) ' <<< "$tree"; then
    echo "A concrete reader entered the DataFusion adapter" >&2
    exit 1
fi
cargo test --profile ci --locked -p scandal-datafusion-consumer

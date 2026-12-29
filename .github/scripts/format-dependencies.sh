#!/usr/bin/env bash
# Resolve each root separately. A workspace-wide graph unifies features with
# executables and tests, which intentionally register the readers.
set -euo pipefail
cargo_cmd=("$@")
if (( ! $# )); then cargo_cmd=(cargo); fi

check_tree() {
    local root=$1 graph forbidden
    shift
    graph=$("${cargo_cmd[@]}" tree --locked -p "$root" --edges normal --prefix none "$@")
    forbidden='^(scandal-next-(formats|parquet|lance|vortex|arrow|tablet|iceberg|duckdb|lance-table)|scandal-(parquet|lance-file|vortex|duckdb-format|iceberg)|parquet|lance|lance-file|vortex-file|iceberg|duckdb)$'
    if tail -n +2 <<<"$graph" | cut -d' ' -f1 | sort -u | grep -E "$forbidden"; then
        echo "Unexpected format dependency of $root" >&2
        exit 1
    fi
}

check_tree scandal-next
check_tree scandal-next-core
check_tree scandal-next-datafusion
check_tree scandal-duckdb-adapter --manifest-path crates/scandal-duckdb/Cargo.toml
# The upstream manifest library itself requires lance-file.
check_tree scandal-next-lance-table --prune lance-table
# Keep checking the dependencies of each table's own metadata implementation.
check_tree scandal-next-iceberg --prune scandal-iceberg
check_tree scandal-iceberg
check_tree scandal-next-duckdb --prune scandal-duckdb-format
check_tree scandal-duckdb-format

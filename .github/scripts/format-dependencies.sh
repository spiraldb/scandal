#!/usr/bin/env bash
# Resolve each root separately. A workspace-wide graph unifies features with
# executables and tests, which intentionally register the readers.
set -euo pipefail
cargo_cmd=("$@")
if (( ! $# )); then cargo_cmd=(cargo); fi

check_tree() {
    local root=$1 graph forbidden own=""
    shift
    case "$root" in
        scandal-next-iceberg) own=scandal-iceberg ;;
        scandal-next-duckdb) own=scandal-duckdb-format ;;
    esac
    graph=$("${cargo_cmd[@]}" tree --locked -p "$root" --edges normal --prefix none "$@")
    forbidden='^(scandal-next-(formats|parquet|lance|vortex|arrow|tablet|iceberg|delta|duckdb|lance-table)|scandal-(parquet|lance-file|vortex|duckdb-format|iceberg)|parquet|lance|lance-table|lance-file|vortex-file|iceberg|duckdb|deltalake|deltalake-core|delta_kernel)$'
    if awk -v own="$own" 'NR>1 && $1 != own {print $1}' <<<"$graph" | sort -u | grep -E "$forbidden"; then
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
check_tree scandal-next-delta
check_tree scandal-next-iceberg
check_tree scandal-next-duckdb

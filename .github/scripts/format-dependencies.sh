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
    forbidden='^(scandal-next-.*|parquet|lance|lance-table|lance-file|vortex-file|iceberg|duckdb|deltalake|deltalake-core|delta_kernel|polars-io|polars-parquet)$'
    # DataFusion itself uses IPC for interchange and spilling.
    if [[ "$root" != scandal-next-datafusion ]]; then forbidden+='|^arrow-ipc$'; fi
    if awk 'NR>1 && $1 !~ /^scandal-next-(core|list)$/ { print $1 }' \
        <<<"$graph" | sort -u | grep -E "$forbidden"; then
        echo "Unexpected format dependency of $root" >&2
        exit 1
    fi
}

check_tree scandal-next
check_tree scandal-next-core
# The upstream expression converter enables vortex/files on the shared
# Vortex library. Keep this exception confined to these two upstream crates.
check_tree scandal-next-datafusion --prune vortex-datafusion --prune vortex
direct=$("${cargo_cmd[@]}" tree --locked -p scandal-next-datafusion --edges normal,features --depth 1 --prefix none)
if grep -E '^vortex feature "(default|files|object_store)"' <<<"$direct"; then
    echo "DataFusion enabled Vortex file access directly" >&2
    exit 1
fi
check_tree scandal-duckdb-adapter --manifest-path crates/scandal-duckdb/Cargo.toml
# The upstream libraries themselves require lance-file and arrow-ipc.
check_tree scandal-next-lance-table --prune lance-table --prune lance-core
check_tree scandal-next-iceberg
check_tree scandal-next-delta
check_tree scandal-next-duckdb
check_tree scandal-next-polars

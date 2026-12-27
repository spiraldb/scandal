#!/usr/bin/env bash
set -eo pipefail
cd "$(dirname "$0")/../.."
(
test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
. /mnt/nvme/sn/ohm-env.sh
export CARGO_TARGET_DIR="$PWD/target"
export CARGO_BUILD_JOBS=6
export CARGO_PROFILE_RELEASE_LTO=off
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
build_example() {
 cargo +ohm -Zohm-defaults=no build --release --example "$@"
}
python3 benchmarks/arms/upstream/prepare.py
(
cache=("$CARGO_BUILD_BUILD_DIR"/release/build/.ohm-split-*/scandal-duckdb-adapter/vortex-duckdb-cache)
export DUCKDB_LIB_DIR="${cache[0]}/duckdb-lib-v2.0.0-x86_64-unknown-linux-gnu-prebuilt"
export DUCKDB_SOURCE_DIR="${cache[0]}/duckdb-source-v2.0.0/duckdb-2.0.0"
export DUCKDB_VERSION=v2.0.0
export VORTEX_VERSION=f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f
test -f "$DUCKDB_LIB_DIR/libduckdb.so"
build_example vortex_native_suites --manifest-path benchmarks/arms/upstream/Cargo.toml
)
build_example compare -p scandal-next-datafusion
build_example duckdb_native_suites --manifest-path crates/scandal-duckdb/Cargo.toml
)

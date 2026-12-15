#!/usr/bin/env bash
# Generated execution campaigns. Run from the workspace root; see docs/SCAN_TESTING.md.
#   controls               save the injected-defect controls and check each strict replay
#   range START COUNT      run seeds START..START+COUNT-1, then strictly replay and reduce failures
#   replay PATH...         strictly replay downloaded records (files or directories)
set -euo pipefail
mode=${1:?expected controls, range or replay}
shift

cargo_cmd=(cargo)
if [[ ${GITHUB_ACTIONS:-} != true ]]; then
    # Locally use the trusted Ohm toolchain in AGENTS.md.
    [[ -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc" ]] || { echo "Install Ohm first" >&2; exit 1; }
    export RUSTUP_TOOLCHAIN=ohm
    cargo_cmd+=(+ohm)
    if [[ -n ${CARGO_BUILD_BUILD_DIR:-} ]]; then
        cargo_cmd+=(--config "build.build-dir='$CARGO_BUILD_BUILD_DIR'")
        unset CARGO_BUILD_BUILD_DIR
    fi
fi
unset SCANDAL_CASE SCANDAL_REDUCE SCANDAL_SAVE_CONTROLS
root=${SCANDAL_CASE_DIR:-target/execution-failures}
mkdir -p "$root"
dir=$(mktemp -d "$(realpath "$root")/$mode.XXXXXX")
export SCANDAL_CASE_DIR="$dir"
echo "Campaign artifacts in $dir"

# Complete discovery before starting any replay. Process substitution would
# lose find's exit status if one of several input paths was missing.
if [[ $mode == replay ]]; then
    (($# > 0)) || { echo "expected record files or directories" >&2; exit 2; }
    find -H "$@" -type f -name '*.json' ! -name '*.meta.json' ! -name progress.json -print0 |
        sort -z >"$dir/records.nul"
    [[ -s $dir/records.nul ]] || { echo "no replay records found" >&2; exit 2; }
fi

# The PR gate reuses the workspace build from its test step.
scope=(-p scandal)
[[ $mode == range ]] || scope=(--workspace --all-features)
{
    echo "revision=${GITHUB_SHA:-$(git rev-parse HEAD)} mode=$mode $*"
    sha256sum Cargo.lock
    "${cargo_cmd[@]}" -V
} | tee "$dir/context.log"
binary=$("${cargo_cmd[@]}" test --profile ci --locked "${scope[@]}" --test generated_execution --no-run \
    --message-format=json-render-diagnostics |
    jq -er 'select(.target.name == "generated_execution" and .executable) | .executable')

# A stale --exact filter exits successfully with zero tests. Require the
# replay marker even on the success path.
replay() {
    local log="$dir/${2:-${1##*/}}.log" status=0
    printf 'Replay %q -> %s\n' "$1" "$log"
    SCANDAL_CASE="$1" timeout -k 5s 2m "$binary" --exact replay_case --nocapture >"$log" 2>&1 || status=$?
    cat "$log"
    grep -q '^replayed=1 seed=' "$log" || { echo "incomplete replay of $1" >&2; return 1; }
    return "$status"
}

case "$mode" in
controls)
    SCANDAL_SAVE_CONTROLS=1 timeout -k 5s 60s "$binary" --exact named::controls_detect_and_reduce_a_single_divergence
    # Each control and its one-row reduction must reproduce exactly its own finding.
    for pair in WrongPayload:Answer SuppressWake:Stalled ExtraByte:Conservation StaleGeneration:StaleGeneration HoldCredit:Conservation; do
        for suffix in "" -minimal; do
            record="$dir/17-${pair%:*}$suffix.json"
            jq -e --arg c "${pair%:*}" --arg k "${pair#*:}" \
                '.case.control == $c and .failure.kind == $k and (.events | length) > 0' "$record" >/dev/null
            status=0
            replay "$record" || status=$?
            [[ $status == 101 ]] || { echo "unexpected exit $status for $record" >&2; exit 1; }
            grep -q "^reproduced ${pair#*:}:" "$dir/${record##*/}.log"
        done
    done
    echo "controls=5 replayed=10" | tee "$dir/summary.log"
    ;;
range)
    start=${1:?expected START COUNT} count=${2:?expected START COUNT}
    status=0
    SCANDAL_CASE_START=$start SCANDAL_CASE_COUNT=$count timeout -k 5s "${TIMEOUT:-90m}" \
        "$binary" --exact generated_cases --nocapture >"$dir/generated.log" 2>&1 || status=$?
    cat "$dir/generated.log"
    if ((status != 0)); then
        [[ -f $dir/progress.json ]] && cat "$dir/progress.json"
        for original in "$dir"/*-original-*.json; do
            [[ -f $original && $original != *.meta.json ]] || continue
            # A reduction is written next to the original; neither clears the failure.
            SCANDAL_REDUCE=1 replay "$original" || true
        done
        exit "$status"
    fi
    grep -F "completed=$start..=$((start + count - 1))" "$dir/generated.log" | tee "$dir/summary.log"
    ;;
replay)
    attempted=0 failed=0
    while IFS= read -r -d '' record; do
        attempted=$((attempted + 1))
        replay "$record" "replay-$attempted" || failed=$((failed + 1))
    done <"$dir/records.nul"
    echo "attempted=$attempted failed=$failed" | tee "$dir/summary.log"
    ((failed == 0))
    ;;
*)
    echo "unknown mode $mode" >&2
    exit 2
    ;;
esac

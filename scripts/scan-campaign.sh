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

# Strict replay of one record in a fresh process; prints its log, returns its status.
replay() {
    local log="$dir/${1##*/}.log" status=0
    SCANDAL_CASE="$1" timeout -k 5s 2m "$binary" --exact replay_case --nocapture >"$log" 2>&1 || status=$?
    cat "$log"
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
            if replay "$record"; then echo "control $record passed" >&2; exit 1; fi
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
    (($# > 0)) || { echo "expected record files or directories" >&2; exit 2; }
    failed=0
    while IFS= read -r record; do
        replay "$record" || failed=$((failed + 1))
    done < <(find "$@" -name '*.json' ! -name '*.meta.json' ! -name progress.json | sort)
    echo "failed=$failed" | tee "$dir/summary.log"
    ((failed == 0))
    ;;
*)
    echo "unknown mode $mode" >&2
    exit 2
    ;;
esac

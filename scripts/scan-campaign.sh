#!/usr/bin/env bash
# Run from the workspace root. Locally use the trusted Ohm subshell in AGENTS.md.
set -euo pipefail
mode=${1:?expected controls, replay, develop or nightly}
case "$mode" in
    controls|replay|develop|nightly) ;;
    *) echo "unknown campaign $mode" >&2; exit 2 ;;
esac

cargo_cmd=(cargo)
rustc_cmd=(rustc)
if [[ ${GITHUB_ACTIONS:-} != true ]]; then
    link="${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm"
    [[ -x "$link/bin/rustc" ]] || { echo "Install Ohm first" >&2; exit 1; }
    export RUSTUP_TOOLCHAIN=ohm
    cargo_cmd+=(+ohm)
    rustc_cmd+=(+ohm)
    # Keep the trusted build directory even with Ohm releases that pass
    # CARGO_BUILD_BUILD_DIR to registry build scripts.
    if [[ -n ${CARGO_BUILD_BUILD_DIR:-} ]]; then
        cargo_cmd+=(--config "build.build-dir='$CARGO_BUILD_BUILD_DIR'")
        unset CARGO_BUILD_BUILD_DIR
    fi
fi
unset SCANDAL_CASE SCANDAL_REDUCE SCANDAL_SAVE_CONTROLS SCANDAL_SCHEDULE_SEED
root=${SCANDAL_CASE_DIR:-target/execution-failures}
mkdir -p "$root"
dir=$(mktemp -d "$(realpath "$root")/$mode.XXXXXX")
export SCANDAL_CASE_DIR="$dir"
echo "Campaign artifacts in $dir"

# Reuse the workspace feature set for the PR gate after nextest. Ask Cargo for
# the actual binary so each fresh replay needs neither a rebuild nor a target path.
scope=(-p scandal)
if [[ $mode == controls || $mode == replay ]]; then
    scope=(--workspace --all-features)
fi
test_cmd=("${cargo_cmd[@]}" test --profile ci --locked "${scope[@]}")
{
    echo "revision=${GITHUB_SHA:-$(git rev-parse HEAD)} mode=$mode scope=${scope[*]}"
    sha256sum Cargo.lock
    "${rustc_cmd[@]}" -Vv
} | tee "$dir/context.log"
binary=$("${test_cmd[@]}" --test generated_execution --no-run --message-format=json-render-diagnostics |
    jq -ers '[.[] | select(.target.name == "generated_execution" and .executable) | .executable]
        | if length == 1 then .[0] else error("expected one generated_execution binary") end')

replay() {
    local path=$1 expected=$2 status=0 log
    if [[ $expected != Clean ]]; then
        # A bare semantic case would generate a fresh schedule. Only the
        # recorded eight-row control and its one-row reduction belong here.
        jq -e --arg kind "$expected" --arg control "$3" --argjson rows "$4" '
            .case.control == $control and .failure.kind == $kind and
            (.case.rows | length) == $rows and (.events | length) > 0
        ' "$path" >/dev/null
    fi
    log="$dir/${path##*/}.log"
    SCANDAL_CASE="$path" timeout -k 5s 60s "$binary" --exact replay_case --nocapture >"$log" 2>&1 || status=$?
    cat "$log"
    [[ $(grep -c 'replayed=' "$log") == 1 ]]
    grep -q 'replayed=1 seed=17 ' "$log"
    if [[ $expected == Clean ]]; then
        [[ $status == 0 ]]
        grep -q '^test result: ok. 1 passed; 0 failed;' "$log"
    else
        [[ $status == 101 ]]
        grep -q "^reproduced $expected:" "$log"
        grep -q '^test result: FAILED. 0 passed; 1 failed;' "$log"
    fi
}

if [[ $mode == controls || $mode == replay ]]; then
    if [[ $mode == controls ]]; then
        source_dir=$dir
        SCANDAL_SAVE_CONTROLS=1 timeout -k 5s 60s "$binary" --exact controls_detect_and_reduce_a_single_divergence
        echo "controls=5 shrunk=5" | tee "$dir/summary.log"
    else
        source_dir=$(realpath "${2:?supply the extracted controls directory}")
    fi
    replay "$PWD/crates/scandal/tests/regressions/execution/nullable.json" Clean
    rows=8
    for suffix in "" -minimal; do
        replay "$source_dir/17-WrongPayload$suffix.json" Answer WrongPayload "$rows"
        replay "$source_dir/17-SuppressWake$suffix.json" Stalled SuppressWake "$rows"
        replay "$source_dir/17-ExtraByte$suffix.json" Conservation ExtraByte "$rows"
        replay "$source_dir/17-StaleGeneration$suffix.json" StaleGeneration StaleGeneration "$rows"
        replay "$source_dir/17-HoldCredit$suffix.json" Conservation HoldCredit "$rows"
        rows=1
    done
    echo "replayed=11 clean=1 answer=2 stalled=2 conservation=4 stale=2" | tee -a "$dir/summary.log"
    exit 0
fi

# Reserve a million seeds per workflow run and 100k per nightly shard.
# Reruns keep the same interval and a separate artifact per attempt.
run=${GITHUB_RUN_NUMBER:?set GITHUB_RUN_NUMBER to the recorded workflow run number}
[[ $run =~ ^[1-9][0-9]{0,9}$ ]]
if [[ $mode == develop ]]; then
    start=$((run * 1000000 + 400000))
    count=2000
    export SCANDAL_SCHEDULE_START="$start" SCANDAL_SCHEDULE_COUNT=10000
    echo "schedule start=$start count=10000 per property" | tee -a "$dir/context.log"
    timeout -k 5s 8m "${test_cmd[@]}" --test schedule_replay -- --nocapture 2>&1 | tee "$dir/schedule.log"
    grep -q '^test result: ok. 2 passed; 0 failed;' "$dir/schedule.log"
    echo "seeds=$start..=$((start+9999)) executed=10000 per property (normal and cancellation)" >>"$dir/schedule.log"
else
    [[ ${SHARD:?expected shard 0 to 3} =~ ^[0-3]$ ]]
    start=$((run * 1000000 + SHARD * 100000))
    count=20000
fi
# Fixed grant, late failure and alias lifetime witnesses run alongside each
# shard. The generated payload host has a different accounting boundary.
timeout -k 5s 4m "${test_cmd[@]}" --lib conservation:: -- --nocapture 2>&1 | tee "$dir/ownership.log"
grep -q '^test .*conservation::ownership::.*::withdrawal_matrix \.\.\. ok$' "$dir/ownership.log"
export SCANDAL_CASE_START="$start" SCANDAL_CASE_COUNT="$count"
echo "run=$run start=$start count=$count" | tee -a "$dir/context.log"
status=0
timeout -k 5s 20m "$binary" --exact generated_cases --nocapture >"$dir/generated.log" 2>&1 || status=$?
cat "$dir/generated.log"
if (( status != 0 )); then
    if [[ -f $dir/progress.json ]]; then cat "$dir/progress.json"; fi
    if (( status == 124 || status == 137 )); then echo "Inconclusive timeout or kill"; fi
    for original in "$dir"/*-original-*.json; do
        [[ -f $original && $original != *.meta.json ]] || continue
        # Strict replay before shrinking. Even a successful replay cannot clear the failure.
        SCANDAL_CASE="$original" SCANDAL_REDUCE=1 timeout -k 5s 2m "$binary" --exact replay_case --nocapture \
            >"$dir/reduction.log" 2>&1 || echo "Reduction process exited with $?"
        cat "$dir/reduction.log"
    done
    exit "$status"
fi
last=$((start + count - 1))
grep -F "completed=$start..=$last" "$dir/generated.log" >"$dir/summary.log"
jq -e --argjson last "$last" --argjson count "$count" '
    select(.pending == null and .completed.last_completed_seed == $last and .completed.variants.reference == $count and .completed.variants.generated == $count)
    | .completed
    | select((.properties | add) == .executed and (.variants | add) == .executed)
    # A bad input, failed assertion or skip cannot reach a successful range summary.
    | .properties |= map_values({generated: ., valid: ., executed: ., skipped: 0, replayed: 0, shrunk: 0})
' "$dir/progress.json" >>"$dir/summary.log"

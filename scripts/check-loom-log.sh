#!/usr/bin/env bash
# Cargo succeeds even when the loom filter selects no models. Check that
# each named concurrency primitive actually ran a model in this invocation.
set -euo pipefail
log=${1:?expected a libtest log from --lib loom -- --format=pretty --color never}
shift
: "${1:?expected a model suite}"
for suite in "$@"; do
    if ! grep -Eq "^test ${suite}::[^ ]+ \.\.\. ok$" "$log"; then
        echo "No passing Loom model for $suite in $log" >&2
        exit 1
    fi
done
grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$log" || {
    echo "Incomplete Loom run or skipped models in $log" >&2
    exit 1
}

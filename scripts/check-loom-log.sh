#!/usr/bin/env bash
# Cargo succeeds even when the loom filter selects no models. Check that
# each concurrency primitive actually ran a model in this invocation. Other modules than those of
# `scandal` can be named after the log.
set -euo pipefail
log=${1:?expected a libtest log from --lib loom -- --format=pretty --color never}
shift
[ $# -gt 0 ] || set -- 'kernel::cursor::.*' 'sync::flight::.*' 'sync::waiter::.*' 'scan::steal::.*'
for suite in "$@"; do
    if ! grep -Eq "^test ${suite}::loom_[^ ]+ \.\.\. ok$" "$log"; then
        echo "No passing Loom model for $suite in $log" >&2
        exit 1
    fi
done
grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$log" || {
    echo "Incomplete Loom run or skipped models in $log" >&2
    exit 1
}

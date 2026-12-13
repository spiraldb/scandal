# Replaying scan execution

The `generated_execution` integration test builds a fresh virtual object and scan per case. It runs alongside the existing `schedule_replay` tests. The two suites have independent seed ranges. Use the normal trusted local Ohm environment from AGENTS.md for the commands below.

## Run a range

```sh
SCANDAL_CASE_START=10000 SCANDAL_CASE_COUNT=1000 SCANDAL_CASE_DIR="$PWD/target/campaigns/10000" \
  cargo +ohm test --profile ci --locked -p scandal --test generated_execution generated_cases -- --exact --nocapture
```

The default range is 0 through 31. Each seed runs a plain reference layout, a neighbor that changes one choice and the generated layout. A subset of nonempty inputs adds cancellation after issue. Each run gets its own scalar check. Ordered output must equal the required prefix, including nulls and duplicates. An unordered LIMIT may take any eligible submultiset of the requested size. Each position in the JSON rows is an original source ordinal. Cuts and deletes refer to those positions. The worked fixture encodes a through d as 97 through 100.

Use one output directory per concurrent shard and feature configuration. `progress.json` is replaced before each variant and at successful completion. A stopped process can leave an inconclusive input there. Extract it with `jq -e '.pending.input' progress.json > interrupted.json` and replay it. Investigate the original stop even if another run succeeds. An event budget overrun is retried once with twice the bound. Exhaustion remains a failure to establish progress.

## Reproduce and reduce

```sh
export SCANDAL_CASE="$PWD/crates/scandal/tests/regressions/execution/nullable.json"
cargo +ohm test --profile ci --locked -p scandal --test generated_execution replay_case -- --exact --nocapture
```

Use an absolute path because Cargo starts the test in the package directory. A plain case runs the declared schedule including its seeded prefix. A record includes every action and observation. Strict replay consumes those events without making new scheduling decisions and checks the first failure too. Missing prerequisites, extra actions and changed outcomes fail replay. Keep the original record and its metadata. Reproduce in a fresh process with the same features, then rerun with `SCANDAL_REDUCE=1` and a dedicated `SCANDAL_CASE_DIR`. Reproducing a failure exits unsuccessfully, including when a reduced record was written. Verify that record independently. Reduction is bounded and preserves the diagnostic and observed interactions. It offers no guarantee of global minimality.

To try this without an engine defect, run the following in a fresh shell.

```sh
export SCANDAL_CASE_DIR="$PWD/target/controls"
SCANDAL_SAVE_CONTROLS=1 cargo +ohm test --profile ci --locked -p scandal --test generated_execution controls_detect_and_reduce_a_single_divergence -- --exact
SCANDAL_CASE="$SCANDAL_CASE_DIR/17-WrongPayload.json" cargo +ohm test --profile ci --locked -p scandal --test generated_execution replay_case -- --exact --nocapture
```

The second command must reproduce an answer mismatch at unchanged cardinality. The other controls are `SuppressWake` and `ExtraByte`. Each also writes a one-row `-minimal.json` example. These controls affect only the test host or oracle.

## What the trace proves

The worker can run after yielding, observing an advanced epoch at registration, or receiving a real waiter callback. A sleeping worker owns its registration. Retirement replaces the worker under a fixed cap. A scan participant keeps publication rights alive during handoff. Cancellation requires workers to finish before a late acknowledgement can rescue a missing wake. After every transition the host sums issued extents and compares them with submitted reads and bytes. Final checks cover both logical drain and outstanding physical work.

The campaign reports actual completion inversions, parked handoffs, advanced epochs and late acknowledgements separately from requested variants. The named tests also establish that resident evidence can eliminate all reads, that eager projection can read rejected payloads, and that coalescing can merge physical requests. These virtual tests use a single immutable object, static predicates, inline compute and unmetered memory. They do not measure throughput or model simultaneous atomic operations. Run the Loom and host tests separately.

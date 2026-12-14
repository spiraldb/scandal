# Replaying scan execution

The `generated_execution` integration test builds a fresh virtual object and scan per case. It runs alongside the existing `schedule_replay` tests. The two suites have independent seed ranges. Run the commands below from the workspace root.

## Run a range

```sh
SCANDAL_CASE_START=10000 SCANDAL_CASE_COUNT=1000 SCANDAL_CASE_DIR="$PWD/target/campaigns/10000" \
  cargo test --profile ci --locked -p scandal --test generated_execution generated_cases -- --exact --nocapture
```

The default range is 0 through 31. Each seed runs a plain reference layout, a neighbor that changes one choice and the generated layout. A subset of nonempty inputs adds cancellation after issue. Each run gets its own scalar check. Ordered output must equal the required prefix, including nulls and duplicates. An unordered LIMIT may take any eligible submultiset of the requested size. Each position in the JSON rows is an original source ordinal. Cuts and deletes refer to those positions. The worked fixture encodes a through d as 97 through 100.

Use one output directory per concurrent shard and feature configuration. `progress.json` is replaced before each variant and at successful completion. A stopped process can leave an inconclusive input there. Extract it with `jq -e '.pending.input' progress.json > interrupted.json` and replay it. Investigate the original stop even if another run succeeds. An event budget overrun is retried once with twice the bound. Exhaustion remains a failure to establish progress.

## Reproduce and reduce

```sh
export SCANDAL_CASE="$PWD/crates/scandal/tests/regressions/execution/nullable.json"
cargo test --profile ci --locked -p scandal --test generated_execution replay_case -- --exact --nocapture
```

Use an absolute path because Cargo starts the test in the package directory. A plain case runs the declared schedule including its seeded prefix. A record includes every action and observation. Strict replay consumes those events without making new scheduling decisions and checks the first failure too. Missing prerequisites, extra actions and changed outcomes fail replay. Keep the original record and its metadata. Reproduce in a fresh process with the same features, then rerun with `SCANDAL_REDUCE=1` and a dedicated `SCANDAL_CASE_DIR`. Reproducing a failure exits unsuccessfully, including when a reduced record was written. Verify that record independently. Reduction is bounded and preserves the diagnostic and observed interactions. It offers no guarantee of global minimality.

To try this without an engine defect, run the following in a fresh shell.

```sh
export SCANDAL_CASE_DIR="$PWD/target/controls"
SCANDAL_SAVE_CONTROLS=1 cargo test --profile ci --locked -p scandal --test generated_execution controls_detect_and_reduce_a_single_divergence -- --exact
SCANDAL_CASE="$SCANDAL_CASE_DIR/17-WrongPayload.json" cargo test --profile ci --locked -p scandal --test generated_execution replay_case -- --exact --nocapture
```

The second command must reproduce an answer mismatch at unchanged cardinality. `SuppressWake` checks progress. `ExtraByte` corrupts the expected charge. `HoldCredit` keeps an actual unacknowledged read. `StaleGeneration` makes a dynamic source return its old predicate after tightening. Each also writes a one-row `-minimal.json` example. These controls affect only the test host, sources or oracle.

## What the trace proves

The worker can run after yielding, observing an advanced epoch at registration, or receiving a real waiter callback. A sleeping worker owns its registration. Retirement replaces the worker under a fixed cap. A `ScanLease` from `scan.acquire_lease()` on an `Arc<Scan>` keeps publication rights alive during handoff. Cancellation requires workers to finish before a late acknowledgement can rescue a missing wake. After every transition the host sums issued extents and compares them with `in_flight_reads` and `in_flight_bytes` in the scheduler resource snapshot. Final checks cover both logical drain and outstanding physical work.

The host drives `scandal::operator::scan::ScanWorker`. Both `step` and the inline driver `drive` return `ScanWorkerProgress`. A host calling `step` executes each `Compute(work)` and passes the result to the issuing worker through `complete`. Subsequent steps deliver batches. A `Yield` needs another turn. A `Blocked` needs a registration check. A worker’s `Done` alone cannot prove the run drained.

The campaign reports actual completion inversions, parked handoffs, advanced epochs and late acknowledgements separately from requested variants. The named tests also establish that resident evidence can eliminate all reads, that eager projection can read rejected payloads, and that coalescing can merge physical requests. The virtual host uses one immutable object and unmetered memory. A dynamic floor can tighten while a read is suspended. Strict replay compares the projected values at each publication, the update action and partition-relative lookup answers. The oracle checks exact and conservative postings against independently interpreted rows. The planner tests check committed row selections directly after each evidence transition. It can also receive `ScanWorkerProgress::Compute(ComputeWork)`, hold and return completed work independently, or observe abandonment. Interaction counters describe events in the same execution. They do not imply a particular relative order unless the name specifies one.

## Coverage and boundaries

| Question | Reproduction and independent check |
| --- | --- |
| Can a wrong value pass at the right cardinality? | `generated_execution` compares entire rows against scalar three-valued predicates. The controls change a value, drop a wake or add a byte. Each must yield a different finding. |
| Can an early exit strand another reader? | `worker_matrix` in `evidence::conjuncts` crosses queued and submitted losing probes with a surviving subscriber and an orphan. `evidence::retirement` covers optional input failure, simultaneous readiness and error precedence. |
| Can an ordered winner retire? | Library tests in `deferred::traversal::ordered` hold the head read under reorder pressure. Unique row IDs expose duplicated children and wrong LIMIT prefixes. A blocked replacement waits for a registration outcome before continuing. |
| Can the last alias outlive its reservation? | Library tests under `conservation::ownership` use a separate 64-byte ledger for interests, submitted transfers, failure, retention, copied data and aliases. Includes synchronous final release across schedulers. These are deterministic pressure cases outside the generated counts. |
| Are local decisions legal? | Properties in `plan/domain`, `compile`, `scan/frontier` and `io/scheduler/demand` compare row membership, proof coverage and physical intervals to independent references. Probe and merge compare tagged results. |
| What about changing facts? | `worker_matrix::partials` covers generation changes. The unnest differential checks sliced lists and predicates. These properties use their own fixtures. |
| Do real adapters agree? | DataFusion's `generated_formats` compares scalar, native reader, memory, local-file and tagged SQL results for Vortex and Parquet. Iceberg tests handle deletes and schema reordering separately. DuckDB tests require a real writer and exercise continuation, projection and repeated bindings. |
| What about executor timing? | Fixed and Tokio hosts exercise real wake delivery. Only a resident fixture counts exact self-wakes. Loom checks selected atomic interactions. These checks make no throughput claim. |

The reordered Iceberg fixture with positional deletes kept 1,000 candidates where aligned columns kept 500. The remapped request carries a row restriction that disables open-time pruning. Both produced the same selected values. Keep this observation separate from answer failures.

## Continuous runs

Use Bash, jq and GNU coreutils from the workspace root. The script selects Ohm locally and uses the repository toolchain in Actions. It writes into a fresh subdirectory of `SCANDAL_CASE_DIR`. Use an absolute path for cross-process runs.

```sh
export SCANDAL_CASE_DIR="$PWD/target/campaigns/local"
scripts/scan-campaign.sh controls
GITHUB_RUN_NUMBER=42 scripts/scan-campaign.sh develop
GITHUB_RUN_NUMBER=42 SHARD=1 scripts/scan-campaign.sh nightly
```

PR tests run the fixed corpus and small properties. The controls job checks both the exit status and exact classification of each strict replay in fresh processes. Download the PR's `execution-<run>-<attempt>` artifact, check out the revision from `context.log`, and run the following against its extracted controls folder. This reads the downloaded traces and writes separate logs.

```sh
scripts/scan-campaign.sh replay /path/to/execution/controls.XXXXXX
```

Develop runs both legacy properties on 10,000 seeds and the new runner on 2,000. Each nightly shard runs 20,000 new seeds. Both include fixed ownership tests. The workflow reserves a million seeds per run number. Shards 0 through 3 start at offsets 0, 100,000, 200,000 and 300,000. Develop starts at 400,000. Reruns preserve the range and separate artifacts by attempt. Weekly checks run host, adapter and concurrency tests. Set `SCANDAL_LARGE_FORMATS=1` to reproduce the weekly 1,021-row cases with ragged final groups. The DuckDB writer and extension are covered in ordinary CI. Retention is 14 days for PR records and 30 days for separate campaigns.

Read `summary.log` for a successful range. Every generated variant must validate and execute or the run fails. Variant counts include zeros. Interaction counts overlap. A pending input, a timeout or a reduction that fails to replay is never evidence of a pass. Preserve the original trace and metadata, group repeated failures by property, first different observation and causal order, and promote a small reproducible example into an ordinary named test. Keep engine corrections separate.

## Initial reference

On unchanged `develop` at `5c463e27454691e53b82e6b8132f172f8f653db1` with Ohm 1.100.0-16, locked CI profile and default features, both legacy properties passed seeds 0–49 in 0.27 s, seed 17 in 0.02 s and 50–10,049 in 51.03 s combined. Seven Loom tests passed in 38.77 s with default features off, the loom feature and the target-scoped loom configuration. These are test durations on one node.

Before deferred compute, two runs over 1,000–10,999 each completed 31,169 variants and 671,344 events in 128.15 s and 130.74 s. With deferred compute the same seeds completed 855,575 events in 136.44 s, including 2,315 executions with reversed returns. Compare future changes with the same generator, features, cases and resource settings on both revisions.

### Stream completion and transfer settlement

In the [staggered Vortex failure](https://github.com/spiraldb/scandal/actions/runs/49215042276/job/151403413701),
the final partition had drained and dropped with 18,300 bytes active. The file
contains several segments of that size. The failure log did not capture the
remaining owner. The deterministic [transfer tests](../crates/scandal-tokio/tests/runtime_suite/transfer_lifetime.rs)
hold the producer after delivery and before acknowledgement on a fixed
thread and on Tokio. Both expose the full 16 KiB charge after consumption.
Settlement leaves only resident credit if the output still aliases a
buffer. Its last drop returns that credit. A separate gate exercises the
wake when a widened read releases its extra transfer bytes after the initial
acknowledgement.

After all producers have stopped, a host that owns the whole scheduler can
wait for transport settlement with `SharedIoPump::wait_for_idle`. Keep its
driver running through the wait. Shared consumers can still retain buffers.
A partition can finish independently of that scheduler-wide boundary.

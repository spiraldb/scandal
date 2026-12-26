# Judge of keyed cores

In `crates/scandal-next-core/tests/scenarios/contracts` the present bridge is gone.

- `mod.rs` defines trials, seeds, observations and expected outcomes.
- `host.rs` drives the same Core serially or on threads and owns the device and watchdog.
- `script.rs` turns a trial into frontier actions, cuts and recipes.
- `reference.rs` wraps Stepped in one mutex and tests the judge against planted errors.
- `selection.rs` checks projection eligibility and root positions against decoded values.
- `values.rs` checks dictionary evaluation and rebuilding after scope release.

The catalogue includes the 105-column dictionary in both landing orders (seeds 0 and 1).
It also supplies the link trials. Each fault now runs directly on its intended trial.
The reference simulates admission, wake counts, link estimates and the whole-batch limit.
Script chooses cuts, expressions and evidence. These trials cannot validate those choices.

Fail lands the failing region before two earlier batches, with a suffix behind it.
Only the ordered prefix and the exact error may leave. Check done, flights and released
(scopes, keys, values, bytes and charges). Premature puts the error first.
Observe looks at the shared page before asking, across a cut and after publication.
A held slot cannot disappear or claim Made before its recipe produces the value.
FalseMade and Missing must fail. Stale Asked and Unasked pass.

Implement `host::Core: Sync` and call `host::threaded::<YourCore>()`. Each thread keeps
one private Worker. Turn submits to its own device while names are borrowed. Land
can run on the host during turns for Positions, Projection, Page(Before) and Overlap(Before).
A barrier test requires two turns and a landing to meet outside the reference mutex.
The host samples output and credit between rounds and declares idle after a whole idle round.
The external watchdog reports trial, seed, count, round and pending worker or host phase.
It never joins a blocked scope on timeout. A round bound catches endless reported progress.

Only Leave(false), Leave(true) and Pressure need one worker to see transient credit
before another turn releases it. Divide uses the actual count, including its one-worker case.
Join and Dictionary can use several workers since the host drains between their landings.

Use Ohm with CARGO_PROFILE_TEST_OPT_LEVEL=1 and `test -p scandal-next-core --test scenarios contracts::`.
The thread matrix uses 1, 2, 8 and 32 workers at seeds 0, 1, 6, 26 and 47
(forward, reverse, empty positions, shuffled and delayed illegal wait).
SCENARIO_SEED and SCENARIO_WORKERS override each axis for replay.

Verified on locked Stepped with Ohm. All six contract tests passed, including 18
rejected faults and a watchdog test blocking worker 1. The matrix passed 955 trials
inside the three-minute budget. With SCENARIO_CASES=20000 and the generated_reference
filter, seeds 0 through 19999 passed. The replacement core was read only.
loc.py counts 1,373 lines across six files, up 145 over the previous bridge-free judge.

# Generated scan tests

The mixed generator checks scans against a row oracle. Set `START` to the first seed. `CASES` overrides `SCANDAL_CASE_COUNT`. A single seed with `CASES=1` reproduces a failure.

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal-next --test generated mixed -- --exact
```

The simulator varies worker counts, I/O completions, cancellation and read failures. Set `SIM_SEED` and `SIM_CASES` to select a range.

```sh
cargo test --profile ci --locked -p scandal-next --test sim oracle::oracle -- --exact
```

Bolero supplies byte inputs to `oracle::fuzzed_cases`. To replay one input, point `SCANDAL_REPLAY` at the file.

```sh
SCANDAL_REPLAY=/absolute/path/to/input cargo test --profile ci --locked -p scandal-next --test sim oracle::replay_case -- --exact
```

The scan campaign workflow runs the generators. The CI workflow runs Loom with target-specific compiler flags and checks the test logs for each model suite.

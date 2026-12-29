# Benchmarks of `crates/scandal`

These scripts capture and compare runs of the engine in `crates/scandal`. The website shows
only the engine in `crates/scandal-next`, whose results live in [results.json](../results.json).

```sh
python3 benchmarks/previous/bench.py run publication --dry-run
python3 benchmarks/previous/bench.py run sql --name before --queries Q6,CB-Q2 --workers 8
python3 benchmarks/previous/bench.py compare --base before --candidate after
python3 benchmarks/previous/bench.py export
```

`published.json` selects the recorded runs under `docs/measurements/` that `export` writes.

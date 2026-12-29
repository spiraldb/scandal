# Benchmark results

[results.json](results.json) holds one record per query: both elapsed times, both CPU times and the
number of runs. The website is generated from it and needs only Python 3.11.

```sh
python3 benchmarks/bench.py validate
python3 benchmarks/bench.py render
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
```

A record names its `suite`, `host`, `format` and `query`, then `baseline_wall_ms`,
`scandal_wall_ms`, `baseline_cpu_ms`, `scandal_cpu_ms` and `runs`. It may add `baseline`, `group`
and `note`. Suites without records are shown as pending.

Only publish results at scale factor 10 or larger, with every answer compared to the baseline's.

Open `docs/index.html` directly, or run `python3 -m http.server 8000 --bind 127.0.0.1 --directory docs`.

The [arms](arms) folder drives the paired runs. See [`docs/BENCHMARKING.md`](../docs/BENCHMARKING.md)
for `ab.py`, build profiles, measurement hygiene, and suite details.

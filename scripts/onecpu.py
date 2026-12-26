"""Check owner instructions per group on 12, 49, 196 and 1,465 lineitem groups.

Usage: python3 scripts/onecpu.py target/release/examples/compare serial2.sql \
    12.parquet 49.parquet 196.parquet 1465.parquet
The two short prefixes use complete groups from SF1 and SF30 respectively.
Set VALGRIND_LIB and PATH for an unpacked Valgrind installation.
"""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def instructions(compare, sql, file, query, profile):
    run = subprocess.run([
        "valgrind", "--tool=callgrind", "--collect-atstart=no",
        "--toggle-collect=*scan*owner*Owner*step*",
        f"--callgrind-out-file={profile}", compare, sql,
        f"lineitem={Path(file).resolve()}", "--partitions", "1",
        "--engines", "owner", "--only", query, "--scan-only",
    ], env=dict(os.environ, TOKIO_WORKER_THREADS="1"),
        check=True, stdout=subprocess.PIPE, text=True)
    if not run.stdout.startswith(f"{query} owner "):
        raise RuntimeError(f"missing query {query}: {run.stdout}")
    with profile.open() as result:
        for line in result:
            if line.startswith("summary:"):
                count = int(line.split()[1])
                if count > 0:
                    return count
    raise RuntimeError(f"empty profile for {query} on {file}")


def main(compare, sql, *files):
    groups = (12, 49, 196, 1465)
    def check(query):
        costs = []
        for n, file in zip(groups, files, strict=True):
            profile = Path(directory) / f"{query}-{n}.cg"
            count = instructions(compare, sql, file, query, profile)
            print(f"{query} {n} {count} {round(count / n)}", flush=True)
            costs.append(count / n)
        if max(costs) > 1.1 * min(costs):
            raise AssertionError(f"{query} instructions per group vary by over 10%: {costs}")

    with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(2) as pool:
        list(pool.map(check, ("QJ", "QG")))


if __name__ == "__main__":
    main(*sys.argv[1:])

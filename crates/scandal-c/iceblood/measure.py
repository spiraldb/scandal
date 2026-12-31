"""Time paired Iceblood scans on the full local ClickBench dataset."""
import argparse
import csv
import hashlib
import os
from pathlib import Path
import re
import resource
import statistics
import subprocess
import sys
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "benchmarks"))
import run


def cpu_ms():
    t = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (t.ru_utime + t.ru_stime) * 1000


def compiler():
    return subprocess.call(["pgrep", "-x", "rustc|clang|cc1|cc1plus|ld.lld|blood"],
                           stdout=subprocess.DEVNULL) == 0


def measure(exe, workers, sql):
    busy = compiler()
    start = cpu_ms()
    p = subprocess.run([exe, "--no-init", "--workers", str(workers), "--stats", sql],
                       capture_output=True, timeout=240)
    cpu = cpu_ms() - start
    if p.returncode:
        raise RuntimeError(p.stderr.decode(errors="replace")[-1000:])
    micros = int(re.search(rb"time_us=(\d+)", p.stderr)[1])
    return micros / 1000, round(cpu, 3), int(busy or compiler()), hashlib.sha256(p.stdout).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("native", type=Path)
    parser.add_argument("patched", type=Path)
    parser.add_argument("data", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--queries", nargs="+", default=[f"C{i}" for i in range(43)])
    args = parser.parse_args()
    os.environ.pop("SCANDAL_TRACE", None)
    data = args.data.resolve() / "parquet"
    if {f.name for f in data.glob("hits_*.parquet")} != {f"hits_{i}.parquet" for i in range(100)}:
        raise ValueError("expected the full 100-file partitioned dataset")
    queries = run.queries(SimpleNamespace(data=args.data, workers=args.workers,
                                         format="parquet", suite="clickbench"), None)
    arms = [("native", args.native.resolve()), ("scandal", args.patched.resolve())]
    with args.output.open("w", buffering=1) as f:
        writer = csv.writer(f)
        writer.writerow(["query", "engine", "round", "ms", "cpu_ms", "compiler_seen", "sha256"])
        for key in args.queries:
            sql = queries[key].replace("OCTET_LENGTH", "STRLEN").replace(
                "FROM hits", f'FROM "{data}/hits_*.parquet"')
            reference = None
            runs = {name: [] for name, _ in arms}
            for trial in range(3):
                for name, exe in arms[::(-1)**(int(key[1:]) + trial)]:
                    result = measure(exe, args.workers, sql)
                    writer.writerow([key, name, trial, *result])
                    if reference is None:
                        reference = result[-1]
                    if reference != result[-1]:
                        raise AssertionError(f"{key} {name} round {trial} output changed")
                    runs[name].append(result[0])
                if trial == 0 and abs(runs["scandal"][0] / runs["native"][0] - 1) <= 0.10:
                    break
            native, adapter = map(statistics.median, runs.values())
            print(key, native, adapter, round(adapter/native, 2), flush=True)


if __name__ == "__main__":
    main()

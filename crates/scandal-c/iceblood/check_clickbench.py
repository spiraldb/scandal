"""Check one ScanDAL execution and native answers for all 172 ClickBench cases."""
import argparse
import csv
import json
import os
from pathlib import Path
import re
import subprocess
from types import SimpleNamespace

from clickbench import SQL, STORES, answers, digest, run, statement


def check_start(stderr, objects):
    starts = re.findall(rb"^scandal scan start objects=(\d+)$", stderr, re.MULTILINE)
    if list(map(int, starts)) != [objects]:
        raise AssertionError(f"expected one ScanDAL start over {objects} objects, got {starts}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("patched", type=Path)
    parser.add_argument("--archive", type=Path,
                        default=Path(__file__).resolve().parents[3] / "benchmarks/iceblood.json")
    parser.add_argument("--data", type=Path, default=Path("/mnt/nvme/clickbench_partitioned"))
    parser.add_argument("--mirror", type=Path, default=Path("/tmp/icebench/s3vx/data"))
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=1200)
    parser.add_argument("--storage", choices=STORES)
    parser.add_argument("--arm", choices=("parquet", "vortex"))
    parser.add_argument("--queries", nargs="+", choices=SQL, default=[f"C{i}" for i in range(43)])
    args = parser.parse_args()
    archive = json.loads(args.archive.read_text())
    if archive["config"]["sql"] != digest(json.dumps(SQL).encode()):
        parser.error("archive uses different ClickBench SQL")
    stores = [args.storage] if args.storage else STORES
    arms = [args.arm] if args.arm else ("parquet", "vortex")
    expected = {}
    for row in archive["samples"]:
        if row["reader"] == "native" and "error" not in row:
            expected.setdefault((row["storage"], row["query"]), set()).add(row["records"])
    for store in stores:
        for key in args.queries:
            if len(expected.get((store, key), ())) != 1:
                parser.error(f"{store} {key} needs an unambiguous native answer")

    failures = []
    for store in stores:
        remote = store == "s3"
        root = args.mirror.resolve() / "bench" if remote else args.data.resolve()
        with run.storage(SimpleNamespace(simulated=remote, data=root.parent)) as (endpoint, requests):
            env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
            env["SCANDAL_TRACE"] = "1"
            if remote:
                url = endpoint["SCANDAL_S3"]
                env.update(AWS_ENDPOINT_URL=url, AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID="test",
                           AWS_SECRET_ACCESS_KEY="test", SCANDAL_S3_ENDPOINT=url)
            for arm in arms:
                for key in args.queries:
                    case = f"{store} {arm} {key}"
                    sql = statement(key, arm, root, remote)
                    requests.clear()
                    cmd = [args.patched.resolve(), "--no-init", "--workers", str(args.workers), sql]
                    try:
                        result = subprocess.run(cmd, env=env, capture_output=True, timeout=args.timeout)
                        if result.returncode:
                            raise ValueError(result.stderr.decode(errors="replace")[-1500:])
                        check_start(result.stderr, 100)
                        if remote and not requests:
                            raise AssertionError("no requests to simulated S3")
                        if answers(result.stdout)["records"] not in expected[store, key]:
                            raise AssertionError("ordered CSV records differ from native Iceblood")
                    except (AssertionError, ValueError, csv.Error, subprocess.TimeoutExpired) as exc:
                        failures.append(f"{case}: {exc}")
                        print(failures[-1], flush=True)
                    else:
                        print(case, "passed", flush=True)
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()

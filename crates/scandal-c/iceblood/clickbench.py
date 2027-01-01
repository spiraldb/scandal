"""Run Iceblood ClickBench, archive OUTPUT, or report OUTPUT or ARCHIVE."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import re
from statistics import geometric_mean, median
import subprocess
import sys
from types import SimpleNamespace

from measure import cpu_ms, run

ARMS = ("native", "parquet", "vortex")
STORES = ("local", "s3")
SQL = run.queries(SimpleNamespace(suite="clickbench"), None)
REPS = range(3)


def statement(query, arm, root, remote):
    ext = "vortex" if arm == "vortex" else "parquet"
    folder = "vortex-file-compressed" if ext == "vortex" else ext
    files = []
    for i in range(100):
        key = f"{folder}/hits_{i}.{ext}"
        path = root / key
        if not path.is_file():
            raise FileNotFoundError(path)
        uri = "s3://bench/" + key if remote else str(path)
        files.append("'" + uri.replace("'", "''") + "'")
    source = "read_parquet([" + ", ".join(files) + "])"
    return SQL[query].replace("OCTET_LENGTH", "STRLEN").replace("FROM hits", "FROM " + source)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def answers(data):
    # Compare ordered CSV records, including duplicate rows and embedded newlines.
    rows = csv.reader(io.StringIO(data.decode(), newline=""), strict=True)
    if not next(rows, None):
        raise ValueError("missing CSV header")
    return dict(answer=digest(data), records=digest(json.dumps(list(rows)).encode()))


def sample(args, prefix, arm, sql, endpoint, requests):
    env = os.environ.copy()
    env.pop("SCANDAL_TRACE", None)
    if endpoint:
        url = endpoint["SCANDAL_S3"]
        env = {k: v for k, v in env.items() if not k.startswith("AWS_")}
        env.update(AWS_ENDPOINT_URL=url, AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID="test",
                   AWS_SECRET_ACCESS_KEY="test", SCANDAL_S3_ENDPOINT=url)
    binary = args.native if arm == "native" else args.patched
    cmd = [binary, "--no-init", "--workers", str(args.workers), "--stats", sql]
    requests.clear()
    start = cpu_ms()
    result = subprocess.run(cmd, capture_output=True, env=env, timeout=args.timeout)
    cpu = cpu_ms() - start
    prefix.with_suffix(".csv").write_bytes(result.stdout)
    prefix.with_suffix(".stderr").write_bytes(result.stderr)
    time = re.search(rb"time_us=(\d+)", result.stderr)
    if result.returncode or not time or int(time[1]) <= 0 or cpu <= 0:
        raise ValueError(f"exit {result.returncode}, check {prefix}.stderr")
    files = sum(map(int, re.findall(rb"scandal_files:\s*(\d+)", result.stderr)))
    if arm != "native" and not files:
        raise ValueError(f"no ScanDAL work in {prefix}.stderr")
    if arm == "native" and files:
        raise ValueError("native binary used ScanDAL")
    row = dict(wall_ms=int(time[1]) / 1000, cpu_ms=round(cpu, 3), scandal_files=files,
               **answers(result.stdout))
    if endpoint:
        heads = requests.count(None)
        if not requests:
            raise ValueError("no requests to simulated S3")
        row.update(heads=heads, gets=len(requests) - heads,
                   transferred_bytes=sum(n for n in requests if n))
    return row


def measure(args):
    args.output.mkdir(parents=True, exist_ok=True)
    config = dict(workers=args.workers, cores=sorted(os.sched_getaffinity(0)),
                  data=str(args.data.resolve()), mirror=str(args.mirror.resolve()),
                  sql=digest(json.dumps(SQL).encode()))
    for name in ("native", "patched"):
        with getattr(args, name).open("rb") as f:
            config[name] = hashlib.file_digest(f, "sha256").hexdigest()
    dirs = [Path(d) for d in os.environ.get("LD_LIBRARY_PATH", "").split(":") if d]
    dirs.append(args.patched.parent / "pkg/objstore/lib")
    for name in ("libibscan.so", "libscandal_iceblood.so"):
        library = next((d / name for d in dirs if (d / name).is_file()), None)
        if library is None:
            raise FileNotFoundError(f"cannot find {name} in {dirs}")
        with library.open("rb") as f:
            config[name] = hashlib.file_digest(f, "sha256").hexdigest()
    failures = []
    manifest = args.output / "config.json"
    if manifest.exists() and json.loads(manifest.read_text()) != config:
        raise ValueError("configuration changed, choose another output directory")
    manifest.write_text(json.dumps(config, indent=2))
    for store in STORES if args.storage == "both" else [args.storage]:
        remote = store == "s3"
        root = args.mirror.resolve() / "bench" if remote else args.data.resolve()
        directory = args.output / store
        directory.mkdir(exist_ok=True)
        with run.storage(SimpleNamespace(simulated=remote, data=root.parent)) as (endpoint, requests):
            for rep in REPS:
                for query in args.queries:
                    offset = (int(query[1:]) + rep) % len(args.arms)
                    for arm in args.arms[offset:] + args.arms[:offset]:
                        prefix = directory / f"{query}-{arm}-{rep}"
                        record = prefix.with_suffix(".json")
                        if record.exists() and not args.force:
                            if "error" not in json.loads(record.read_text()):
                                continue
                        record.unlink(missing_ok=True)
                        print(prefix.name, store, flush=True)
                        try:
                            sql = statement(query, arm, root, remote)
                            row = sample(args, prefix, arm, sql, endpoint, requests)
                        except subprocess.TimeoutExpired as exc:
                            prefix.with_suffix(".csv").write_bytes(exc.stdout or b"")
                            prefix.with_suffix(".stderr").write_bytes(exc.stderr or b"")
                            row = dict(error=f"timeout after {exc.timeout} seconds")
                        except (OSError, ValueError, csv.Error) as exc:
                            row = dict(error=str(exc))
                        if "error" in row:
                            failures.append(f"{prefix}: {row['error']}")
                        row.update(query=query, reader=arm, rep=rep, storage=store)
                        tmp = prefix.with_suffix(".tmp")
                        tmp.write_text(json.dumps(row) + "\n")
                        tmp.replace(record)
                        print(json.dumps(row), flush=True)

    if failures:
        raise SystemExit("Failed samples (rerun to retry)\n" + "\n".join(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    if sys.argv[1:2] == ["archive"]:
        parser.add_argument("output", type=Path)
        parser.add_argument("destination", type=Path, nargs="?")
        parser.add_argument("--date", required=True, help="measurement date (YYYY-MM-DD)")
        parser.add_argument("--revision")
        parser.add_argument("--build-revision")
        args = parser.parse_args(sys.argv[2:])
        data = results(args.output)
        data["config"]["date"] = args.date
        for key in ("revision", "build_revision"):
            if getattr(args, key):
                data["config"][key] = getattr(args, key)
        for row in data["samples"]:
            if "error" in row:
                # Diagnostics can contain local paths. Keep the failure and sample identity.
                row["error"] = "timeout" if row["error"].startswith("timeout after") else "failed"
        encoded = json.dumps(data, separators=(",", ":")) + "\n"
        if args.destination:
            args.destination.write_text(encoded)
        else:
            sys.stdout.write(encoded)
        return
    if sys.argv[1:2] == ["report"]:
        parser.add_argument("output", type=Path)
        report(parser.parse_args(sys.argv[2:]).output)
        return
    parser.add_argument("native", type=Path)
    parser.add_argument("patched", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--data", type=Path, default=Path("/mnt/nvme/clickbench_partitioned"))
    parser.add_argument("--mirror", type=Path, default=Path("/tmp/icebench/s3vx/data"))
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--storage", choices=(*STORES, "both"), default="both")
    parser.add_argument("--queries", nargs="+", choices=SQL, default=list(SQL))
    parser.add_argument("--arms", nargs="+", choices=ARMS, default=list(ARMS))
    parser.add_argument("--timeout", type=int, default=1200)
    parser.add_argument("--force", action="store_true", help="replace selected samples")
    args = parser.parse_args()
    args.native = args.native.resolve()
    args.patched = args.patched.resolve()
    measure(args)


def results(output):
    if output.is_file():
        return json.loads(output.read_text())
    config = json.loads((output / "config.json").read_text())
    config.pop("data")
    config.pop("mirror")
    config["iceblood"] = "0.4.2"
    samples = []
    for store in STORES:
        for path in sorted((output / store).glob("C*.json")):
            row = json.loads(path.read_text())
            if "transferred_bytes" in row:
                row["requested_bytes"] = row.pop("transferred_bytes")
            samples.append(row)
    return dict(config=config, samples=samples)


def report(output):
    data = results(output)
    config = data["config"]
    when = f" on {config['date']}" if "date" in config else ""
    print("# Iceblood on ClickBench\n")
    print(f"We measured Iceblood {config['iceblood']}{when} with {config['workers']} workers "
          f"on {len(config['cores'])} cores using the full ClickBench dataset "
          "(100 million rows in 100 partitions). Each query names all files explicitly. "
          "The queries use the shared DuckDB and DataFusion benchmark ordering, with "
          "STRLEN for byte length. Query numbers start at zero.\n")
    if "revision" in config:
        print(f"Measurement revision `{config['revision']}`.", end="")
        if "build_revision" in config:
            print(f" The binaries were built at `{config['build_revision']}`.", end="")
        print("\n")
    print("Both speedups use native Iceblood reading Parquet as the baseline. "
          "The Parquet comparison changes the reader. The Vortex comparison changes both "
          "the reader and the file format. Iceblood has no native Vortex reader. "
          "The adapter opens the first file for its schema and reopens it during execution.\n")
    print("The driver rotates reader order across queries and repetitions. "
          "Time columns show median wall / CPU milliseconds across three fresh processes. "
          "Wall time comes from Iceblood’s query timer. CPU includes process startup and "
          "output, and excludes the storage simulator. Speedups (wall / CPU) divide native Parquet time "
          "by ScanDAL time. Each mean uses only complete queries with matching ordered "
          "CSV data across all readers and repetitions for that storage system.\n")
    for store, label in zip(STORES, ("Local disk", "Simulated S3")):
        rows, failures = {}, []
        for row in data["samples"]:
            if row["storage"] != store:
                continue
            if "error" in row:
                failures.append(f"- {row['query']} {row['reader']} run {row['rep'] + 1} — {row['error']}")
                continue
            if row["reader"] != "native" and not row["scandal_files"]:
                raise ValueError(f"missing ScanDAL work for {store} {row['query']} {row['reader']}")
            rows[row["query"], row["reader"], row["rep"]] = row
        if not rows and not failures:
            continue
        print(f"## {label}\n")
        if store == "s3":
            print("The simulator adds 30 ms per request and limits each transfer to 100 MiB/s. "
                  "The adapter issues a HEAD request on each file open. The simulator counts "
                  "the full requested range before sending data, including requests cancelled "
                  "by native Iceblood before completion.\n")
        print("| Query | Native Parquet | ScanDAL Parquet | ScanDAL Vortex | Parquet speedup | Vortex speedup | Answers |")
        print("| --- | ---: | ---: | ---: | ---: | ---: | --- |")
        ratios, notes, traffic = [], [], []
        for query in SQL:
            cells, samples, times, io_cells = [], [], [], []
            for arm in ARMS:
                group = [rows[query, arm, r] for r in REPS if (query, arm, r) in rows]
                samples.extend(group)
                if len(group) != len(REPS):
                    cells.append("—")
                    io_cells.append("—")
                    continue
                wall, cpu = (median(s[k] for s in group) for k in ("wall_ms", "cpu_ms"))
                times.append((wall, cpu))
                cells.append(f"{wall:.2f} / {cpu:.2f}")
                if store == "s3":
                    io_cells.append(" / ".join(f"{median(s[k] for s in group):,}"
                                               for k in ("gets", "heads", "requested_bytes")))
            status = "match" if len(times) == 3 else "incomplete"
            if len({s["answer"] for s in samples}) > 1:
                mismatch = len({s["records"] for s in samples}) > 1
                if mismatch:
                    status = "excluded"
                elif status == "match":
                    status = "same data"
                reason = "ordered CSV data differ" if mismatch else "only headers or CSV formatting differ"
                if query == "C24" and mismatch:
                    reason += ". Equal EventTime values can tie at LIMIT, which the output cannot verify"
                hashes = [f"{s['reader']} run {s['rep'] + 1} `{s['answer'][:12]}`" for s in samples]
                notes.append(f"- {query} {reason}. SHA-256 prefixes in run order are " + ", ".join(hashes) + ".")
            speedups = ["—", "—"]
            if status in ("match", "same data"):
                ratios.append([base / value for pair in times[1:]
                               for base, value in zip(times[0], pair)])
                pw, pc, vw, vc = ratios[-1]
                speedups = [f"{pw:.2f}× / {pc:.2f}×", f"{vw:.2f}× / {vc:.2f}×"]
            print("|", " | ".join([query, *cells, *speedups, status]), "|")
            if store == "s3":
                traffic.append("| " + " | ".join([query, *io_cells]) + " |")
        print()
        if ratios:
            pw, pc, vw, vc = map(geometric_mean, zip(*ratios))
            print(f"Geometric means over {len(ratios)} queries were {pw:.2f}× wall and "
                  f"{pc:.2f}× CPU for ScanDAL Parquet, and {vw:.2f}× wall and "
                  f"{vc:.2f}× CPU for ScanDAL Vortex.\n")
        else:
            print("No complete matching queries were available for a mean.\n")
        if failures:
            print("Failed samples\n")
            print(*sorted(failures), sep="\n", end="\n\n")
        if notes:
            print("### Answer differences on " + label.lower().replace("s3", "S3") + "\n")
            print(*notes, sep="\n", end="\n\n")
        if traffic:
            print("### Median GET requests / HEAD requests / requested bytes\n")
            print("| Query | Native Parquet | ScanDAL Parquet | ScanDAL Vortex |")
            print("| --- | ---: | ---: | ---: |")
            print(*traffic, sep="\n", end="\n\n")
    print("[Benchmark index](../benchmarks.md)")


if __name__ == "__main__":
    main()

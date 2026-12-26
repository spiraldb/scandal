"""D103 orchestration for compare and duckdb_native_suites. No SQL execution here."""
import argparse
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess as sp
import sys
import time

from summary import FIRST, FIELDS, summarize

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BIN = ROOT / "target/release/examples"
SN = Path("/mnt/nvme/sn")
TP = Path("/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1")
CB = Path("/mnt/nvme/clickbench_partitioned")
BENCH = Path.home() / ".cargo/git/checkouts/vortex-0eff073da78b9952/f76caba/vortex-bench"
SHORT = "T1 T6 T9 T18 C2 C13 C20 C24".split()
HOSTS = ("DataFusion", "DuckDB")
FORMATS = ("Parquet", "Vortex")
V1, V2 = "Vortex V1", "Vortex V2"
CORE, OLD = "new core", "current Scandal"


def sql_queries():
    # Same DataFusion queries and deterministic tie breaks as the two-engine suite.
    tp = (ROOT / "crates/scandal-bench/src/tpch_gen.rs").read_text()
    queries = {"T" + n: sql for n, sql in re.findall(r'"Q(\d+)",\s*"([^"]+)"', tp)}
    queries["T11"] += ", ps_partkey"
    cb = (ROOT / "benchmarks/sql/clickbench_queries.sql").read_text()
    for i, line in enumerate(filter(str.strip, cb.splitlines())):
        sql = line.split(";")[0]
        if i == 7:
            sql += ", 1"
        elif i not in (25, 26, 42):
            key = {18: "1,2,3", 23: '"WatchID"', 34: "2", 39: "1,2,3,4,5"}.get(i, "1")
            if i in (11, 14, 16, 17, 30, 31, 32, 40, 41):
                key = "1,2"
            prefix = " ORDER BY " if i == 17 else ", "
            sql = sql.replace(" LIMIT ", prefix + key + " LIMIT ")
        queries[f"C{i}"] = sql
    assert set(queries) == {f"T{i}" for i in range(1, 23)} | {f"C{i}" for i in range(43)}
    return queries


def inputs(fmt, click):
    ext = fmt.lower()
    folder = CB / ("vortex-file-compressed" if ext == "vortex" else ext) if click else TP / ext
    files = sorted(folder.glob(f"*.{ext}"))
    if click:
        assert set(files) == {folder / f"hits_{i}.{ext}" for i in range(100)}
    else:
        assert len(files) == 8
    return files


def arms(host, fmt, cursor):
    names = [FIRST, CORE, OLD]
    if cursor:
        names.append("cursor")
    return names + ([V1, V2] if fmt == "Vortex" else [host + "'s own reader"])


def invoke(host, fmt, q, workers, arm, cursor, sql):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SCANDAL_", "VORTEX_", "MALLOC_"))
           and k not in ("COMPARE_EMIT", "DISABLE_OPTIMIZERS", "MODES")}
    env.update(MALLOC_MMAP_THRESHOLD_="1000000000", MALLOC_TRIM_THRESHOLD_="100000000000",
               TOKIO_WORKER_THREADS=str(workers), RAYON_NUM_THREADS=str(workers),
               VORTEX_BENCH_DIR=str(BENCH), SCANDAL_ANSWER="answer.tmp")
    click = q.startswith("C")
    files = inputs(fmt, click)
    folder = cursor if arm == "cursor" else BIN
    if host == "DataFusion":
        mode = {FIRST: "new", CORE: "owner", OLD: "old", V2: "v2", "cursor": "cursor"}.get(arm, "df")
        tables = ["hits=" + ",".join(map(str, files))] if click else [f"{p.stem}={p}" for p in files]
        Path("query.sql").write_text(f"-- {q}\n{sql};\n")
        cmd = [folder / "compare", "query.sql", *tables, "--partitions", workers, "--engines", mode]
    else:
        native = arm in (V1, V2)
        binary = "vortex_native_suites" if native else "duckdb_native_suites"
        env["MODES"] = {FIRST: "next", CORE: "next", "cursor": "next", OLD: "scandal"}.get(arm, "read")
        if arm == "cursor":
            env["SCANDAL_CURSOR"] = "1"
        if arm == CORE:
            env["SCANDAL_OWNER"] = "1"
        env["VORTEX_SCAN_V2"] = str(int(arm == V2))
        suite = fmt.lower() if click else ("tpchv" if fmt == "Vortex" else "tpch")
        stem = files[0].parent
        cmd = [folder / binary, suite, workers, 0, stem / "hits_*" if click else stem, q[1:]]
    answer = Path("answer.tmp")
    answer.unlink(missing_ok=True)
    proc = sp.run(["/usr/bin/time", "-f", "%M", "-o", "rss", *map(str, cmd)],
                  env=env, capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(f"{proc.returncode}: {proc.stderr[-3000:]}")
    for warning in proc.stderr.splitlines():
        if warning.startswith("cursor fallback"):
            print(fmt, q, warning, file=sys.stderr, flush=True)
            with Path("fallbacks.log").open("a") as log:
                print(host, fmt, q, workers, warning, file=log)
    line, = [x for x in proc.stdout.splitlines() if x.startswith("sample,")]
    _, wall, cpu, reads, size, rows = line.split(",")
    stats = [int(wall)/1e6, int(cpu)/1e6, int(reads), int(size),
             int(Path("rss").read_text()) * 1024, int(rows) if rows else ""]
    return stats, hashlib.sha256(answer.read_bytes()).hexdigest()


def jobs(args):
    for w in ([8] if args.proof else [8, 1, 32]):
        for host in HOSTS:
            for fmt in FORMATS:
                names = arms(host, fmt, args.cursor)
                for index, q in enumerate(SHORT if args.proof or w != 8 else sql_queries()):
                    for rep in range(3):
                        offset = (index + rep) % len(names)
                        for arm in names[offset:] + names[:offset]:
                            yield (host, fmt, q, w, arm, rep)


def checkpoint(job):
    return Path("samples") / ("-".join(map(str, job)) + ".json")


def session(args):
    sql = sql_queries()
    start = time.monotonic()
    session_id = time.time_ns()
    previous = None
    for job in jobs(args):
        path = checkpoint(job)
        if path.exists():
            continue
        elapsed = time.monotonic() - start
        # Prefer whole comparisons. Large queries may span multiple sessions.
        if elapsed > 100 or (previous != job[:4] and elapsed > 65):
            return
        previous = job[:4]
        print(*job, flush=True)
        try:
            stats, answer = invoke(*job[:-1], args.cursor, sql[job[2]])
            record = dict(stats=stats, answer=answer, session=session_id)
        except Exception as exc:
            record = dict(error=str(exc), session=session_id)
            print("FAILED", exc, flush=True)
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(record))
        temp.replace(path)


def report(args):
    groups = {}
    for job in jobs(args):
        path = checkpoint(job)
        if path.exists():
            groups.setdefault(job[:4], {}).setdefault(job[4], []).append(json.loads(path.read_text()))
    errors = []
    rows = []
    for key, samples in groups.items():
        host, fmt, q, w = key
        expected = arms(host, fmt, args.cursor)
        if any(len(samples.get(name, [])) != 3 for name in expected):
            continue
        bad = {name: r["error"] for name in expected for r in samples[name] if "error" in r}
        if bad:
            errors.append([*key, bad])
            continue
        reference = samples[FIRST][0]["answer"]
        mismatch = [name for name in expected if any(r["answer"] != reference for r in samples[name])]
        if mismatch:
            errors.append([*key, mismatch])
            continue
        for name in expected:
            cols = zip(*(r["stats"] for r in samples[name]))
            rows.append([host, fmt, q, name, w, *(median(c) if "" not in c else "" for c in cols)])
    with Path("results.tmp").open("w") as f:
        csv.writer(f).writerows([FIELDS, *rows])
    Path("results.tmp").replace("results.csv")
    Path("errors.json").write_text(json.dumps(errors, indent=2))
    summarize(Path("results.csv"))
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proof", action="store_true", help="eight shortlisted queries at 8 workers only")
    parser.add_argument("--cursor", type=Path, help="directory of the cursor-enabled compare and duckdb_native_suites binaries")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--session", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.session:
        return session(args)
    out = (args.out or SN / "bench" / ("arms-proof" if args.proof else "arms-full")).resolve()
    if not out.is_relative_to(SN / "bench"):
        parser.error("choose a run directory below /mnt/nvme/sn/bench")
    if args.cursor:
        args.cursor = args.cursor.resolve()
    out.mkdir(parents=True, exist_ok=True)
    os.chdir(out)
    lock = open("run.lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    sp.run(["bash", HERE / "build.sh"], check=True)
    files = [p for fmt in FORMATS for click in (False, True) for p in inputs(fmt, click)]
    binaries = [BIN / n for n in ("compare", "duckdb_native_suites", "vortex_native_suites")]
    if args.cursor:
        binaries.extend(args.cursor / name for name in ("compare", "duckdb_native_suites"))
    stamp = {}
    for p in binaries + [HERE / "run.py", BENCH / "sql/clickbench_queries.sql", *sorted((BENCH / "sql/tpch").glob("q*.sql"))]:
        with p.open("rb") as source:
            stamp[str(p)] = hashlib.file_digest(source, "sha256").hexdigest()
    stamp.update({str(p): [p.stat().st_size, p.stat().st_mtime_ns] for p in files})
    stamp.update(proof=args.proof, queries=sql_queries())
    manifest = Path("manifest.json")
    if manifest.exists() and json.loads(manifest.read_text()) != stamp:
        parser.error("inputs changed, choose a fresh --out directory")
    if not manifest.exists():
        Path("manifest.tmp").write_text(json.dumps(stamp, indent=2))
        Path("manifest.tmp").replace(manifest)
    Path("samples").mkdir(exist_ok=True)
    cmd = [SN / "quiet.sh", "timeout", "-k", "2", "112", sys.executable, HERE / "run.py", "--session"]
    if args.proof:
        cmd.append("--proof")
    if args.cursor:
        cmd.extend(["--cursor", args.cursor])
    remaining = lambda: sum(not checkpoint(j).exists() for j in jobs(args))
    for job in jobs(args):
        path = checkpoint(job)
        if path.exists() and "error" in json.loads(path.read_text()):
            path.rename(path.with_suffix(".failed"))
    pending = remaining()
    if pending:
        sp.run(["cat", *files], stdout=sp.DEVNULL, check=True)
    while pending:
        rc = sp.call(cmd, env={k: v for k, v in os.environ.items() if k != "ALL"})
        left = remaining()
        if rc not in (0, 124, 137) or left == pending:
            raise SystemExit(f"quiet.sh returned {rc}, {left} pending, see {out}")
        pending = left
        report(args)
    errors = report(args)
    print(out / "results.csv")
    if errors:
        raise SystemExit(f"{len(errors)} invalid comparisons, see {out}/errors.json")


if __name__ == "__main__":
    main()

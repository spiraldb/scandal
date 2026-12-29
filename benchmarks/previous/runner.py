"""Run the existing binaries sequentially. Build and hash outside timed trials."""
import json
import os
import platform
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from measurements import HOSTS, QUERIES, ROOT, read, require
from publish import RUNS, encode, identifier, load_run, sha256
from suites import DF, DUCK, SUITE_NAMES, jobs


def inputs(suite, mirror):
    """Fingerprint the local fixtures shared by the SQL hosts or mirrored for taxi."""
    if suite == "taxi":
        return {name: sha256(mirror / name) for name in ("taxi.parquet", "taxi.vortex")}
    if suite not in ("sql", "scaling", "storage"):
        return {}
    root = ROOT / "target/bench-data"
    paths = [path for dataset in ("tpchgen_sf1", "clickbench_sql_10000000")
             for path in sorted((root / dataset).glob("*/*")) if path.suffix in (".parquet", ".vortex")]
    require(len(paths) == 18, f"expected SF1 and 10M datasets in {root}")
    return {str(path.relative_to(root)): sha256(path) for path in paths}


def build_environment():
    env = dict(os.environ, VORTEX_SCAN="v1", RUSTUP_TOOLCHAIN="ohm",
               CARGO_PROFILE_SAMPLY_CODEGEN_UNITS="16", CARGO_PROFILE_SAMPLY_DEBUG="false",
               CARGO_PROFILE_SAMPLY_INCREMENTAL="false")
    env.pop("SCANDAL_BENCH_PHASES", None)
    rustc = Path(env.get("RUSTUP_HOME", Path.home() / ".rustup")) / "toolchains/ohm/bin/rustc"
    require(os.access(rustc, os.X_OK), "Ohm is missing. Install Ohm before building the benchmarks.")
    version = subprocess.check_output(["rustc", "+ohm", "-V"], env=env, text=True).strip()
    return env, version


def build(names, env):
    paths = {}
    for duck in (False, True):
        targets = sorted(name for name in names if (name in {DUCK, "taxi_duck"}) == duck)
        if not targets:
            continue
        cmd = ["cargo", "+ohm", "-Zohm-defaults=no", "build", "--locked", "--profile", "samply",
               "--message-format=json-render-diagnostics"]
        if duck:
            cmd += ["--manifest-path", "crates/scandal-duckdb/Cargo.toml"]
        else:
            cmd += ["-p", "scandal-bench", "--features", "taxi-s3"]
        for target in targets:
            cmd += ["--example" if duck or target == "taxi_df" else "--bench", target]
        output = subprocess.check_output(cmd, text=True, cwd=ROOT, env=env)
        for entry in map(json.loads, output.splitlines()):
            if entry.get("executable") and entry["target"]["name"] in targets:
                paths[entry["target"]["name"]] = Path(entry["executable"])
    require(paths.keys() == names, f"missing build artifacts {names - paths.keys()}")
    return paths


def configure(opts, suite):
    rounds = opts.iterations or (1 if opts.suite == "smoke" else 5)
    meta = dict(version=1, suite=suite, rounds=rounds, label=opts.label or platform.platform())
    if suite in ("sql", "storage", "scaling"):
        meta["workers"] = [1, 4, 8, 18] if suite == "scaling" else opts.workers
    if suite in ("sql", "scaling"):
        meta["hosts"] = list(HOSTS) if opts.host == "all" else [opts.host]
    if suite == "sql":
        meta["queries"] = opts.queries.split(",") if opts.queries else QUERIES
        if opts.suite == "smoke":
            meta.update(queries=["Q6"], hosts=["df"])
        require(len(set(meta["queries"])) == len(meta["queries"]) and set(meta["queries"]) <= set(QUERIES),
                f"invalid or repeated query, choose from {','.join(QUERIES)}")
    if suite == "taxi":
        require(rounds >= 2, "taxi includes one discarded round")
    if suite in ("storage", "merge"):
        require(rounds % 2, "use odd iterations for a single median run")
    if suite in ("storage", "merge", "probes"):
        meta["label"] += ", simulated 30 ms" if suite != "merge" else ", local and simulated 30 ms"
    return meta


def plan_run(opts):
    require(not opts.mirror or opts.suite in ("taxi", "publication"), "--mirror applies to taxi")
    require(opts.suite == "sql" or (opts.host == "all" and not opts.queries),
            "--queries and --host apply only to sql")
    require(opts.iterations is None or opts.iterations > 0, "iterations must be positive")
    require(opts.workers > 0, "workers must be positive")
    require(opts.workers == 8 or opts.suite in ("sql", "storage", "smoke", "publication"),
            "--workers applies to SQL and storage")
    require(opts.label is None or all(c.isalnum() or c in " .,+()/−_-" for c in opts.label),
            "use plain text in --label")
    suites = SUITE_NAMES if opts.suite == "publication" else ["sql" if opts.suite == "smoke" else opts.suite]
    mirror = opts.mirror.resolve() if opts.mirror else None
    plan = {s: configure(opts, s) for s in suites}
    commands = {s: list(jobs(s, meta, mirror or "<mirror>")) for s, meta in plan.items()}
    return plan, commands, mirror


def run(opts):
    plan, commands, mirror = plan_run(opts)
    if opts.dry_run:
        for suite, group in commands.items():
            for job in group:
                print(suite, job.binary, *job.args, "->", job.filename)
        return
    if "taxi" in plan:
        require(mirror and all((mirror / f"taxi.{ext}").is_file() for ext in ("vortex", "parquet")),
                "taxi requires --mirror DIR containing taxi.parquet and taxi.vortex. It also reads public S3.")
    start = datetime.now(timezone.utc)
    directory = RUNS / identifier(opts.name or start.strftime("%Y%m%dT%H%M%SZ"))
    require(not directory.exists(), f"run already exists: {directory}")
    env, version = build_environment()
    if opts.host == "duck":
        require((ROOT / "target/bench-data/tpchgen_sf1").is_dir(), "run smoke once to create DuckDB inputs")
    names = {job.binary for group in commands.values() for job in group}
    paths = build(names, env)
    binaries = {k: sha256(v) for k, v in paths.items()}
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT))
    directory.mkdir(parents=True)
    print("Capturing", directory, flush=True)
    for suite, meta in plan.items():
        out = directory / suite
        out.mkdir()
        meta.update(revision=revision, dirty=dirty, compiler=version, platform=platform.platform(),
                    started=start.isoformat(), profile="samply", codegen_units=16,
                    cpus=sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                    binaries={}, files={}, commands=[])
        for job in commands[suite]:
            print(suite, job.filename, flush=True)
            path = out / job.filename
            meta["binaries"][job.binary] = binaries[job.binary]
            meta["commands"].append([job.binary, *["<mirror>" if arg == str(mirror) else arg for arg in job.args]])
            with path.open("xb") as log, (out / (job.filename + ".err")).open("xb") as errors:
                # DuckDB reports to stderr. Merge sends its first-output samples there too.
                stderr = subprocess.STDOUT if job.binary in (DUCK, "drivers_bench") else errors
                status = subprocess.run([paths[job.binary], *job.args], env=env, cwd=ROOT,
                                        stdout=log, stderr=stderr).returncode
            require(status == 0, f"{job.binary} exited {status}, see {path} and {path}.err")
            # The DataFusion banner includes an absolute checkout path.
            if job.binary == DF:
                path.write_bytes(path.read_bytes().replace(bytes(ROOT), b"<checkout>"))
            meta["files"][job.filename] = sha256(path)
        meta["inputs"] = inputs(suite, mirror)
        data = read(suite, out, meta)
        (out / "summary.json").write_text(encode(data))
        (out / "manifest.json").write_text(encode(meta))
    # Write the completion marker last. A partial multi-suite run cannot be published.
    (directory / "run.json").write_text(encode(list(plan)))
    print("Validated", directory.name)


def compare(base, candidate):
    records = [load_run(RUNS / identifier(name) / "sql", "sql") for name in (base, candidate)]
    for key in ("workers", "queries", "hosts", "rounds", "platform", "cpus",
                "profile", "inputs", "compiler", "codegen_units"):
        require(records[0][0][key] == records[1][0][key], f"incomparable {key}")
    before, after = (r["local"] for _, r in records)
    print("host,query,format,base_scandal_ms,candidate_scandal_ms,change_pct")
    for h in before:
        for q in before[h]:
            for offset, fmt in ((1, "Parquet"), (3, "Vortex")):
                a, b = before[h][q][offset], after[h][q][offset]
                print(f"{h},{q},{fmt},{a:.3f},{b:.3f},{100*(b/a-1):+.2f}")

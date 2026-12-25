"""Run from the checkout containing target/tools/list, passing compare and an output directory."""
import json
import pathlib
import resource
import subprocess
import sys
import time

binary, directory = sys.argv[1:]
out = pathlib.Path(directory)
out.mkdir(parents=True, exist_ok=True)
cases = [line.split() for line in pathlib.Path("target/tools/list").read_text().splitlines()]


def cpu():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (usage.ru_utime + usage.ru_stime) * 1000


def scan(file, case, workers, engine, seed, trace):
    args = [binary, file, case.removesuffix(".p"), "--workers", str(workers),
            "--store", "2000", "--requests", "128", "--seed", str(seed), "--engine", engine]
    if trace:
        args.append("--trace")
    start = time.time()
    before = cpu()
    result = subprocess.run(args, text=True, capture_output=True, timeout=120)
    elapsed = cpu() - before
    if result.returncode:
        raise RuntimeError(args, result.stderr)
    if trace:
        (out / f"{case}.{workers}.{engine}.trace").write_text(result.stderr)
    fields = dict(item.split("=") for item in result.stdout.split()[2:])
    return dict(case=case, workers=workers, engine=engine, start=start, end=time.time(),
                cpu=round(elapsed, 3), **{k: float(v) if k == "ms" else int(v)
                                         for k, v in fields.items() if k != "hash"})


for trace in (False, True):
    for index, (file, case) in enumerate(cases):
        for workers in (8, 16):
            path = out / f"{case}.{workers}.{'trace.' if trace else ''}json"
            if path.exists():
                continue
            rows = []
            for rep in range(1 if trace else 5):
                engines = ["old", "new"]
                if (rep + index + workers // 8) % 2:
                    engines.reverse()
                for engine in engines:
                    rows.append(scan(file, case, workers, engine, index * 5 + rep, trace))
            assert len({r["rows"] for r in rows}) == 1, rows
            path.write_text(json.dumps(rows, indent=2))
            print(path, flush=True)

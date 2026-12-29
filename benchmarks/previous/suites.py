"""One job plan for capture and manifest validation."""
from dataclasses import dataclass

from measurements import HOSTS, PAGES, STORAGE, WORKLOADS

SUITE_NAMES = ("sql", "taxi", "scaling", "storage", "probes", "merge")
DF = "datafusion_tpch_clickbench"
DUCK = "duckdb_tpch_clickbench"
SCALING = ["CB-Q2", "CB-SUM", "CB-AVG"]


@dataclass(frozen=True)
class Job:
    binary: str
    args: list
    filename: str


def jobs(suite, meta, mirror):
    n = str(meta["rounds"])
    if suite in ("sql", "storage", "scaling"):
        for workers in meta["workers"] if suite == "scaling" else [meta["workers"]]:
            queries = {"scaling": SCALING, "storage": list(STORAGE)}.get(suite, meta.get("queries"))
            store = "s3_30ms" if suite == "storage" else "nvme"
            for host in meta.get("hosts", ["df"]):
                if host == "df":
                    name = {"storage": "storage", "scaling": f"df-scale-{workers}"}.get(suite, f"df-{workers}")
                    args = ["--sf", "1", "--cb-rows", "10000000", "--df-pushdown-filters", "true",
                            "--first-batch", "--store", store, "--partitions", str(workers)]
                else:
                    name = f"duck-after-{workers}" if suite == "scaling" else f"duck-{workers}"
                    args = ["--suite", "all", "--threads", str(workers)]
                yield Job(DF if host == "df" else DUCK,
                          args + ["--iters", n, "--query", ",".join(queries)], name + ".txt")
    elif suite == "taxi":
        for store in ("local", "s3"):
            for query in WORKLOADS:
                for host in HOSTS:
                    yield Job("taxi_" + host, [n, str(mirror) if store == "local" else store, query],
                              f"taxi-{store}-{host}-{query}.csv")
    elif suite == "merge":
        for page in PAGES:
            yield Job("drivers_bench", ["--only", "merge", "--iters", n, "--merge-window-rows", str(page)],
                      f"merge-{page}.txt")
    elif suite == "probes":
        yield Job("probe_bench", ["--only", "random", "--store", "s3_30ms", "--iters", n], "probes.txt")

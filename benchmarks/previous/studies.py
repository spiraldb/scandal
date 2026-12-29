"""Describe the host and integration benchmarks with their own baselines."""

import csv
from collections import defaultdict
from html import escape
from math import ceil, log2

from experiments import RUN, delete_layouts
from measurements import DOCS, FORMATS, HOSTS, SUITES, positive, require
from pages import (
    REPO,
    Pair,
    Study,
    cell,
    comparison,
    disclosure,
    links,
    profile,
    spread,
    table,
)


def revision(record):
    ref = record.get("revision") or record.get("recorded_in") or record["name"]
    return escape(ref[:8]) + (" (modified)" if record.get("dirty") else "")


def historical_locality():
    src = "performance/predicate-work.csv"
    groups = defaultdict(list)
    with (DOCS / src).open() as stream:
        for r in csv.DictReader(stream):
            if r["rtt_ns"] == "0" and r["variant"] == "tip":
                groups[r["case"]].append(r)
    rows = []
    for case in ("Clustered", "Scattered"):
        group = groups[case]
        values = {(int(r["rows"]), int(r["reads"]), int(r["bytes"])) for r in group}
        require(len(group) == 6 and len(values) == 1, f"unexpected locality trials for {case}")
        n, reads, size = values.pop()
        rows.append([case, f"{n:,}", reads, f"{size:,}", spread([int(r["wall_ns"]) / 1e6 for r in group])])
    require(rows[0][1] == rows[1][1], "locality needs matching row counts")
    body = ""
    body += table(
        "In memory · six trials · median and range in ms",
        ["Matches", "Rows out", "Reads", "Bytes", "Elapsed"],
        rows,
    )
    body += "<p>In-memory ranges inside Scandal · #166, #168 and #169 on 39deda78 · no native baseline.</p>"
    return body + links(
        ("All nine layouts", REPO + "docs/performance/predicate-work.md"), ("Trials (CSV)", src)
    )


def lance():
    body = ""
    summary = defaultdict(list)
    queries = {
        "narrow": "Narrow",
        "lance_mixed": "Mixed",
        "wide": "Wide",
        "sparse_take": "Sparse take",
        "clustered_1pct": "Clustered 1%",
        "scattered_0.1pct": "Scattered 0.1%",
        "scattered_50pct": "Scattered 50%",
        "selective_limit": "Filtered LIMIT",
    }
    for size, label in [(1000000, "One file"), (125000, "Eight fragments")]:
        path = f"{RUN}/lance-{size}.csv"
        groups = defaultdict(dict)
        with (DOCS / path).open() as stream:
            for r in csv.DictReader(stream):
                key = r["query"], r["engine"]
                require(
                    int(r["rows_per_file"]) == size
                    and r["input_rows"] == "1000000"
                    and r["round"] not in groups[key],
                    f"unexpected Lance sample {key}",
                )
                groups[key][r["round"]] = (float(r["ms"]), int(r["read_bytes"]))

        def cell(query, engine, *, volume=False, groups=groups):
            if query == "sparse_take" and engine == "DataFusionLance":
                return "—"
            samples = groups[query, engine]
            require(set(samples) == set("12345"), f"missing Lance trials for {query} {engine}")
            if not volume:
                return spread([value for value, _ in samples.values()])
            time, size_bytes = sorted(samples.values())[2]
            return f"{time:.2f}<small>{size_bytes / 1e6:.2f} MB</small>"

        for q in queries:
            for reader in ("Lance", "ScandalTable"):
                summary[q].append(spread([t for t, _ in groups[q, reader].values()]))
        body += f'<h2 id="layout-{size}">{label}</h2>'
        body += table(
            "Median ms and range · five rounds",
            ["Workload", "Lance", "DataFusion + Lance", "Scandal table"],
            [
                [label, *(cell(q, e) for e in ("Lance", "DataFusionLance", "ScandalTable"))]
                for q, label in queries.items()
            ],
        )
        body += "<details><summary>Bytes read and other controls</summary>"
        body += table(
            "Time in ms and decimal MB read in the median trial",
            ["Workload", "Lance", "DataFusion + Lance", "Scandal table"],
            [
                [label, *(cell(q, e, volume=True) for e in ("Lance", "DataFusionLance", "ScandalTable"))]
                for q, label in queries.items()
            ],
        )
        body += """<p>Lance can read projected columns before filtering (early) or afterwards (late).
Choosing the faster setting per query assumes prior knowledge.</p>"""
        body += table(
            "Forced Lance policies · median ms and range",
            ["Filter", "AllEarly", "AllLate", "Scandal table"],
            [
                [queries[q], *(cell(q, e) for e in ("LanceAllEarly", "LanceAllLate", "ScandalTable"))]
                for q in list(queries)[4:]
            ],
        )
        if size == 1000000:
            body += table(
                "Direct file readers · median ms and range",
                ["Workload", "Lance file", "Scandal file"],
                [[queries[q], cell(q, "LanceFile"), cell(q, "ScandalFile")] for q in list(queries)[:4]],
            )
        body += """<p>The sparse take reads 977 sorted positions. Giving Lance internal row IDs
excludes the cost of finding them.</p>"""
        body += table(
            "Sparse take · median ms and range",
            ["Unit", "Lance offsets", "Lance known IDs", "Scandal offsets"],
            [["ms", *(cell("sparse_take", e) for e in ("Lance", "LanceKnownRowIds", "ScandalTable"))]],
        )
        body += "</details>"
        body += links((f"{label} samples (CSV)", path))
    body += disclosure(
        "Method, checks and read counters",
        """<p>Lance 14.0.3 · DataFusion 54.2 · base badb4406 · eight physical cores · default Lance threads.
The timer runs from query construction through collection. SQL includes planning and has no positional take.
We checked Arrow types, values, qualifying IDs and ordered takes before timing.</p>
<p>Read counters include cache hits and differ by reader boundary. Cancellation makes LIMIT counts approximate.</p>""",
        anchor="scope",
    )
    body += links(
        ("Earlier thread tests", REPO + "docs/performance/lance-v2.md"),
        ("Harness", REPO + "crates/scandal-lance-bench/README.md"),
        ("Manifest", RUN + "/manifest.json"),
        ("Reproduce", REPO + "benchmarks/scan-study.md"),
    )
    overview = table(
        "Median ms · Lance dataset scanner and Scandal table reader",
        ["Projection or filter", "Lance · 1", "Scandal · 1", "Lance · 8", "Scandal · 8"],
        [[name, *summary[q]] for q, name in queries.items()],
    )
    overview += profile("Compare decoding and Arrow conversion on wide scans with one and eight fragments.")
    caption = "Lance v2.2 · 1M rows · 1 or 8 fragments · 5 warm rounds · excludes dataset open"
    return Study("lance", "Lance", caption, overview, body, "Lance")


def iceberg(deletes):
    engines = ["iceberg-df", "duckdb", "scandal"]
    times = defaultdict(dict)
    answers = defaultdict(set)
    plans = (DOCS / RUN / "iceberg-plans.txt").read_text()
    require(
        plans.count("ScandalAggExec: format=parquet, mode=Partial, aggs=[COUNT(*), SUM(amount)]") == 3,
        "recheck Iceberg aggregate pushdown plans",
    )
    with (DOCS / RUN / "iceberg.csv").open() as stream:
        for r in csv.DictReader(stream):
            if r["iteration"] == "median":
                continue
            q, engine = r["query"], r["engine"]
            samples = times[q, engine]
            i = int(r["iteration"])
            require(i not in samples, "duplicate Iceberg sample")
            samples[i] = positive(float(r["ms"]))
            answers[q].add((r["count"], r["sum"]))
    rows = []
    for q in ("registration", "full", "range", "sparse"):
        group = [times[q, e] for e in engines]
        require(
            len(answers[q]) == 1 and all(set(g) == set(range(1 if q == "registration" else 10)) for g in group),
            f"inconsistent Iceberg trials for {q}",
        )
        rows.append([q.title() + (" first" if q != "registration" else ""), *(f"{g[0]:.2f}" for g in group)])
        if q == "full":
            rows.append(
                [
                    "Register + first full",
                    *(f"{times['registration', e][0] + times[q, e][0]:.2f}" for e in engines),
                ]
            )
        if q != "registration":
            rows.append([q.title() + " warm", *(spread([g[i] for i in range(1, 10)]) for g in group)])
    overview = table(
        "Elapsed ms · first full query includes registration · warm medians over 9 repeats",
        ["Phase", "Iceberg + DF 54", "DuckDB", "Scandal + DF 56"],
        [
            [label, *(cell(value) for value in values)]
            for label, values in [
                ("Open + full", [times["registration", e][0] + times["full", e][0] for e in engines]),
                *(
                    (q.title() + " warm", [[times[q, e][i] for i in range(1, 10)] for e in engines])
                    for q in ("full", "range", "sparse")
                ),
            ]
        ],
    )
    body = '<div id="snapshot"></div>'
    body += table(
        "Local ms · first execution and warm median with range (nine repeats)",
        ["Phase", "Iceberg + DF 54", "DuckDB", "Scandal + DF 56"],
        rows,
    )
    body += """<p>Apache Iceberg 0.11 uses DataFusion 54.2. Scandal uses DataFusion 56.
DuckDB 2.0.1 includes Python conversion. The stacks differ in planning and execution.</p>"""
    body += disclosure(
        "Method and result checks",
        """<p>Base badb4406 · four cores · warm filesystem · unpartitioned snapshot without deletes.
Only Full immediately follows registration. Scandal reads manifests during registration.
Apache Iceberg defers that work until the scan.</p><p>Range selects 1,024 consecutive IDs. Sparse selects one bucket across every row group.
Scandal pushed down partial counts and sums for all three queries. All 90 counts and sums matched the generator.</p>""",
    )
    body += links(
        ("Samples", RUN + "/iceberg.csv"),
        ("Plans", RUN + "/iceberg-plans.txt"),
        ("Manifest", RUN + "/manifest.json"),
        ("Reproduce", REPO + "benchmarks/scan-study.md"),
    )
    body += delete_layouts()
    history = """
<p>This separate experiment compares Scandal with a parquet-rs reader that decodes the projected
columns before filtering. It uses contiguous ranges of positional deletes in eight files.
At 50% the deletes cover entire row groups. The settings differ from the newer test above.</p>"""
    for store, name in [("nvme", "Local NVMe"), ("s3_30ms", "Simulated 30 ms storage")]:
        data = deletes["stores"][store]
        history += table(
            name + " · median time in ms",
            ["Deleted", "Post-filter", "Scandal", "Scandal MB"],
            [
                [f"{pct}%", f"{b['ms']:.1f}", f"{s['ms']:.1f}", f"{s['bytes'] / 1e6:.1f}"]
                for pct, b, s in zip(
                    deletes["delete_pcts"], data["native-post-filter"], data["scandal-iceberg"], strict=True
                )
            ],
        )
    history += links(
        ("Summary · base 57397a83", deletes["source"]),
        ("Delete harness", REPO + "crates/scandal-bench/benches/iceberg_deletes_bench.rs"),
    )
    body += disclosure("Earlier delete density sweep", history, anchor="primitives-iceberg")
    caption = "Whole stacks · Iceberg v3 · 33.6M rows · 16 Parquet files · warm local storage"
    return Study("iceberg", "Iceberg", caption, overview, body, "Iceberg DuckDB DataFusion Parquet")


def query_table(values, baseline, samples, offset):
    bound = max(1, ceil(max(abs(log2(b / a)) for _, a, b in values)))
    rows = []
    for q, a, b in values:
        position = 50 + 48 * log2(b / a) / bound
        dot = f'<span class="ratio" aria-hidden="true" style="--position:{position:.2f}%"></span>'
        times = [spread(v) for v in samples[q][offset : offset + 2]] if samples else [f"{a:,.2f}", f"{b:,.2f}"]
        rows.append([q, *times, f"{b / a:.3f}", dot])
    measure = "Median ms and range" if samples else "Median ms"
    return table(
        f"{measure} · left of center means Scandal took less time · log scale 1/{2**bound} to {2**bound}×",
        ["Query", baseline, "Scandal", "Time ratio", "Equal at 1"],
        rows,
    )


def sql_study(sql, cb):
    local = sql["data"]["local"]
    queries = SUITES["TPC-H SF1"]
    summary = []
    body = '<div id="local"></div>'
    body += (
        "<p>Each query counts once. Slower counts include small differences within run-to-run variation.</p>"
    )
    log_links = [("Run details", sql["source"])]
    if sql["data"]["samples"]:
        for host, label in HOSTS.items():
            log_links.append((label + " samples", f"{sql['directory']}/{host}-{sql['workers']}.txt"))
    body += links(("TPC-H SF1", "#sql"), ("ClickBench", "#clickbench"), ("Synthetic", "#synthetic"))
    for ident, title, desc, data, sources in [
        (
            "sql",
            "TPC-H SF1",
            (
                f"{escape(sql['label'])} · {revision(sql)} · {sql['workers']} workers · "
                f"{sql['rounds']} warm rounds. Scandal optimizer rules enabled."
            ),
            {h: {q: local[h][q] for q in queries} for h in HOSTS},
            log_links,
        ),
        (
            "clickbench",
            "ClickBench · 43 queries",
            (
                "About 100 million rows in 100 files per format. Base badb4406, eight workers on CPUs 0–7, "
                "Scandal rules enabled. The logs retain medians of three warm rounds. "
                "DataFusion restarted at Q34 after an interruption. Other builds and trials ran on separate cores."
            ),
            cb["data"],
            [
                ("Query text", REPO + "benchmarks/sql/clickbench_queries.sql"),
                ("Manifest", RUN + "/manifest.json"),
                ("Reproduce", REPO + "benchmarks/scan-study.md"),
                *((HOSTS[h] + " log", src) for h, src in cb["sources"].items()),
            ],
        ),
        (
            "synthetic",
            "Synthetic ClickBench · nine queries",
            (
                f"10 million generated rows · {revision(sql)} · "
                f"{sql['workers']} workers · {sql['rounds']} warm rounds with Scandal rules. This is a different workload."
            ),
            {h: {q: local[h][q] for q in SUITES["ClickBench 10M"]} for h in HOSTS},
            log_links,
        ),
    ]:
        check = "Row counts only" if ident == "clickbench" else "Values compared within each host"
        body += f'<h2 id="{ident}">{title}</h2><p class="conditions">{check}</p>'
        rows, plots = [], []
        for host, name in HOSTS.items():
            for j, (fmt, label) in enumerate(FORMATS.items()):
                values = [(q, *r[2 * j : 2 * j + 2]) for q, r in data[host].items()]
                reader = f"{name} · {label}"
                anchor = f"{ident}-{host}-{fmt}"
                suite = {"sql": "TPC-H", "clickbench": "ClickBench", "synthetic": "Synthetic"}[ident]
                suite += f" · {sum(b > a for _, a, b in values)}/{len(values)}"
                summary.append(
                    Pair(
                        reader,
                        suite,
                        *(sum(t[k] for t in values) for k in (1, 2)),
                        name + " " + label,
                        "benchmark-sql.html#" + anchor,
                    )
                )
                rows.append(
                    (
                        reader,
                        *(f"{sum(t[k] for t in values):,.1f}" for k in (1, 2)),
                        f"{sum(b > a for _, a, b in values)} / {len(values)}",
                    )
                )
                samples = None if ident == "clickbench" else sql["data"]["samples"].get(host)
                plot = query_table(values, "Native" if j == 0 else "Vortex v1", samples, 2 * j)

                plots.append(
                    f'<details id="{anchor}"><summary>{reader} · {len(values)} queries</summary>{plot}</details>'
                )
        body += table(
            "Sum of query medians in ms", ["Comparison", "Baseline", "Scandal", "Longer with Scandal"], rows
        )
        body += "\n".join(plots) + disclosure("Run conditions and samples", f"<p>{desc}</p>" + links(*sources))
    caption = "Sum of query medians · slower with Scandal / total · ClickBench 43 checks row counts only"
    if not revision(sql).startswith("badb4406"):
        caption += f" · other suites {revision(sql)}"
    return Study(
        "sql",
        "SQL suites",
        caption,
        comparison(summary, "Engine · format", "Suite · slower"),
        body,
        "DataFusion DuckDB Parquet Vortex",
    )


def storage(taxi, work):
    summary = []
    caption = (
        f"NYC taxi · S3 from GCP · {taxi['rounds'] - 1} warm rounds · excludes setup · cache hits possible"
    )
    if not revision(taxi).startswith("badb4406"):
        caption += f" · {revision(taxi)}"
    body = """<div id="storage"></div><div id="storage-taxi"></div>"""
    for store, title in [("s3", "Live S3"), ("local", "Local mirror")]:
        rows, startup = [], []
        for key, stores in taxi["data"]["samples"].items():
            h, f = key.split("-")
            for i, name in enumerate(["Full", "Filtered", "LIMIT 1,024"]):
                a, b = stores[store][i]
                first = taxi["data"]["startup"][key][store][i]
                startup.append([f"{HOSTS[h]} · {FORMATS[f]}", name, *map(cell, first)])
                if store == "s3":
                    summary.append(Pair(f"{HOSTS[h]} · {FORMATS[f]}", name, a, b, HOSTS[h] + " " + FORMATS[f]))
                rows.append([f"{HOSTS[h]} · {FORMATS[f]}", name, "—" if a is None else spread(a), spread(b)])
        body += f'<h2 id="taxi-{store}">{title}</h2>'
        body += table(
            f"{title} · median ms and range over {taxi['rounds'] - 1} rounds",
            ["Engine · format", "Query", "Native or Vortex v1", "Scandal + rules"],
            rows,
        )
        body += disclosure(
            title + " · setup + first query",
            table(
                "One observation in ms · engine setup plus round 1 · cache state uncontrolled",
                ["Engine · format", "Query", "Native or Vortex v1", "Scandal + rules"],
                startup,
            ),
        )
    body += disclosure(
        "Queries and validation",
        f"""<p>One file per format · November 2023 NYC trips · {escape(taxi["label"])} · {revision(taxi)}.
Full sums tips. Filtered requires at least 5 miles, a $20–100 fare and a positive tip.
LIMIT stops after 1,024 trips with $2 tips.</p><p>We checked counts and tip checksums,
then used rounds 2–{taxi["rounds"]} for warm medians. Each reader reuses its session. DataFusion shares an S3 client across readers.
DuckDB can cache remote data. These times include any cache hits. The remote DuckDB
Vortex v1 baseline is unavailable.</p>""",
    )
    body += links(
        ("Taxi run", taxi["source"]),
        ("DataFusion filter CSV", taxi["directory"] + "/" + taxi["data"]["files"]["s3/selective/DF"]),
        ("DuckDB LIMIT CSV", taxi["directory"] + "/" + taxi["data"]["files"]["s3/limit/DuckDB"]),
        ("All samples", "https://github.com/spiraldb/scandal/tree/develop/docs/" + taxi["directory"]),
    )
    body += f"""<h2 id="storage-work">Simulated storage</h2>
<p>These are separate DataFusion experiments on simulated storage. They cannot explain the live S3
timings above. {escape(work["label"])} · {revision(work)}. Each row shows counters from the
median-time run. The two ClickBench queries use the synthetic 10 million row fixture.</p>"""
    rows = []
    for q, sides in work["data"].items():
        for side in ("baseline", "scandal"):
            ms, heads, gets, size, peak = sides[side]
            rows.append(
                [
                    q + (" · Vortex" if q == "CB-Q24" else " · Parquet"),
                    "Scandal" if side == "scandal" else "Baseline",
                    f"{ms:,.1f}",
                    heads,
                    gets,
                    f"{size / 1e6:.2f}",
                    peak,
                ]
            )
    body += table(
        "Elapsed time, requests, decimal MB requested and peak concurrent requests",
        ["Workload", "Reader", "ms", "HEAD", "GET", "MB", "Peak"],
        rows,
    )
    body += '<p>Readers choose their own concurrency here. <a href="benchmark-budget.html">Compare with a shared limit.</a></p>'
    body += links(
        ("Simulated run", work["source"]), ("Latency sweep", "benchmark-archive.html#storage-latency")
    )
    overview = (
        comparison(summary, "Engine · format", "Query")
        + '<p class="note" data-match="DuckDB Vortex">— No remote DuckDB Vortex v1 baseline.</p>'
    )
    return Study("storage", "Amazon S3", caption, overview, body, "DataFusion DuckDB Parquet Vortex")

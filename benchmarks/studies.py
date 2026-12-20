"""Describe the host and integration benchmarks with their own baselines."""

import csv
from collections import defaultdict
from html import escape
from math import ceil, log2

from experiments import RUN, delete_layouts
from measurements import DOCS, FORMATS, HOSTS, SUITES, positive, require
from pages import REPO, Study, links, spread, table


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
    body = """<h2 id="history">Earlier Parquet experiment</h2>
<p>Two Parquet filters returned the same number of rows. When those rows were scattered,
the scan had to fetch many more ranges. Selectivity alone leaves out an important part of the cost.</p>"""
    body += table(
        "In memory · six trials · median and range in ms",
        ["Matches", "Rows out", "Reads", "Bytes", "Elapsed"],
        rows,
    )
    body += """
<p>We measured work inside Scandal on generated layouts. The reads above are ranges in an
in-memory fixture. They do not measure network requests or physical disk traffic.</p>
<p>This historical build includes changes #166, #168 and #169 on top of 39deda78.
The original investigation varied how Scandal chose boundaries for reading Parquet pages.
It included no native reader.</p>"""
    return body + links(
        ("All nine layouts", REPO + "docs/performance/predicate-work.md"), ("Trials (CSV)", src)
    )


def lance():
    finding = (
        "For a scattered 0.1% filter, Scandal trailed Lance on one file and finished sooner "
        "on eight. Lance led on the wide scan in both layouts."
    )
    body = """<p>For the scattered 0.1% filter, Scandal’s median fell from 66.86 to 27.04 ms
when we split the same data into eight fragments. Lance’s changed from 51.70 to 48.85 ms.
For the 18-column projection, Lance finished sooner in both layouts.</p>
<p>One million generated events, 23 columns, Lance v2.2, warm local storage. We used Lance’s
default thread settings on eight physical cores of a shared Xeon. The tables compare dataset
scans. Opening the dataset is outside the timer. Splitting files also changes
how much work the readers can schedule concurrently.</p>"""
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
    body += """<h2 id="scope">What was checked</h2>
<p>Scandal based on badb4406, Lance 14.0.3 and DataFusion 54.2. We verified Arrow types, values,
qualifying IDs and ordered takes before timing query construction through batch collection.
SQL includes planning and has no equivalent positional take. These are unindexed scans.</p>
<p>Lance and Scandal count bytes at different points in the reader. Both include reads served
by the operating system cache. Cancellation makes LIMIT counts approximate.</p>"""
    body += links(
        ("Earlier thread tests", REPO + "docs/performance/lance-v2.md"),
        ("Harness", REPO + "crates/scandal-lance-bench/README.md"),
        ("Manifest", RUN + "/manifest.json"),
        ("Reproduce", REPO + "benchmarks/scan-study.md"),
    )
    return Study(
        "lance",
        "Read Lance",
        finding,
        "Do more Lance fragments help?",
        body,
        {"Lance": "", "DataFusion": "layout-1000000"},
    )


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
    body = """<p>DuckDB took 105 ms to register the table and run the first full query, Scandal 137 ms
and Apache Iceberg with DataFusion 362 ms. Scandal had the lowest warm medians for both
filtered queries. Registration alone hides work the readers defer until the first scan.</p>
<p>These are three software stacks on one Iceberg v3 snapshot. Apache Iceberg 0.11 requires
DataFusion 54.2. Scandal uses DataFusion 56. DuckDB 2.0.1 uses its Iceberg extension.
Those differences prevent us from attributing the timings to the scan layer alone.</p>
<h2 id="snapshot">Opening and reading a snapshot</h2>"""
    body += table(
        "Local ms · first execution and warm median with range (nine repeats)",
        ["Phase", "Iceberg + DF 54", "DuckDB", "Scandal + DF 56"],
        rows,
    )
    body += """<p>16 unpartitioned Parquet files, 33.6 million rows, no deletes or schema changes.
Range selects 1,024 adjacent IDs. Sparse selects one bucket across every row group.
All 90 counts and sums matched the generator.</p>
<p>Scandal based on badb4406, four pinned CPUs, warm filesystem. Only the full query immediately
followed registration. DuckDB includes conversion to Python. Scandal reads manifests during
registration. Apache Iceberg defers that work until the scan.</p>
<p>With the Scandal optimizer rules installed, all three plans pushed partial counts and sums
into Scandal. DataFusion combined those partial results. We see the range predicates and
bucket filter in the scan plans too.</p>"""
    body += links(
        ("Samples", RUN + "/iceberg.csv"),
        ("Plans", RUN + "/iceberg-plans.txt"),
        ("Manifest", RUN + "/manifest.json"),
        ("Reproduce", REPO + "benchmarks/scan-study.md"),
    )
    body += delete_layouts()
    body += """<h2 id="primitives-iceberg">Historical density sweep</h2>
<p>This separate experiment compares Scandal with a parquet-rs reader that decodes the projected
columns before filtering. It uses contiguous ranges of positional deletes in eight files.
At 50% the deletes cover entire row groups. The settings differ from the newer test above.</p>"""
    for store, name in [("nvme", "Local NVMe"), ("s3_30ms", "Simulated 30 ms storage")]:
        data = deletes["stores"][store]
        body += table(
            name + " · median time in ms",
            ["Deleted", "Post-filter", "Scandal", "Scandal MB"],
            [
                [f"{pct}%", f"{b['ms']:.1f}", f"{s['ms']:.1f}", f"{s['bytes'] / 1e6:.1f}"]
                for pct, b, s in zip(
                    deletes["delete_pcts"], data["native-post-filter"], data["scandal-iceberg"], strict=True
                )
            ],
        )
    body += links(
        ("Summary · base 57397a83", deletes["source"]),
        ("Delete harness", REPO + "crates/scandal-bench/benches/iceberg_deletes_bench.rs"),
    )
    return Study(
        "iceberg",
        "Open Iceberg",
        "DuckDB finished the first full query sooner, including setup. Scandal had lower warm times for both filtered queries.",
        "When does Iceberg pay for setup?",
        body,
        {"Iceberg": "", "Parquet": "deletes", "DataFusion": "snapshot", "DuckDB": "snapshot"},
    )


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
    pairs = [local["duck"][q][:2] for q in queries]
    longer = sum(b > a for a, b in pairs)
    saved = sum(a - b for a, b in pairs)
    best = max(range(len(pairs)), key=lambda i: pairs[i][0] - pairs[i][1])
    finding = (
        f"With DuckDB on Parquet, Scandal took longer on {longer} of 22 TPC-H queries. "
        f"The sum of medians was {abs(saved):.0f} ms {'lower' if saved > 0 else 'higher'}."
    )
    body = f"""<p id="local">{finding} {queries[best]} alone changed from {pairs[best][0]:.1f} to
{pairs[best][1]:.1f} ms. This count includes small differences.</p>
<p>Each row compares two readers inside one engine, from planning through output.
Parquet uses the host’s native reader. Vortex uses upstream v1. The sum gives each query
one execution. We divide Scandal’s median by the baseline for each dot. A ratio of
2 means Scandal took twice as long. The axis changes to fit each table.</p>
<p>Both hosts check output values against a reference reader for TPC-H and the synthetic
suite. The full ClickBench experiment checks only row counts.</p>"""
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
        body += f'<h2 id="{ident}">{title}</h2><p>{desc}</p>'
        rows, plots = [], []
        for host, name in HOSTS.items():
            for j, (fmt, label) in enumerate(FORMATS.items()):
                values = [(q, *r[2 * j : 2 * j + 2]) for q, r in data[host].items()]
                reader = f"{name} · {label}"
                anchor = f"{ident}-{host}-{fmt}"
                rows.append(
                    (
                        reader,
                        *(f"{sum(t[k] for t in values):,.1f}" for k in (1, 2)),
                        f"{sum(b > a for _, a, b in values)} / {len(values)}",
                    )
                )
                samples = None if ident == "clickbench" else sql["data"]["samples"].get(host)
                plot = query_table(values, "Native" if j == 0 else "Vortex v1", samples, 2 * j)
                opened = " open" if anchor == "sql-duck-pq" else ""
                plots.append(
                    f'<details id="{anchor}"{opened}><summary>{reader} · {len(values)} queries</summary>{plot}</details>'
                )
        body += table(
            "Sum of query medians in ms", ["Comparison", "Baseline", "Scandal", "Longer with Scandal"], rows
        )
        body += links(*sources) + "\n".join(plots)
    return Study(
        "sql",
        "Run analytics",
        finding,
        "What does an SQL summary hide?",
        body,
        {"DuckDB": "sql-duck-pq", "Parquet": "sql", "Vortex": "sql-df-vx", "DataFusion": "sql-df-pq"},
        revision(sql).split()[0],
    )


def storage(taxi, work):
    pairs = taxi["data"]["pairs"]
    dense, selective, _ = pairs["df-vx"]["s3"]
    limit = pairs["duck-pq"]["s3"][2]
    finding = (
        f"With Scandal, DataFusion’s filtered Vortex query went from {selective[0]:.0f} to {selective[1]:.0f} ms. "
        f"DuckDB’s Parquet LIMIT query went from {limit[0]:.0f} to {limit[1]:.0f} ms."
    )
    body = f"""<p id="storage">{finding}</p>
<p>Even on the same Vortex file, the effect depended on the query. A full scan in DataFusion
took {dense[0]:.0f} ms with Vortex v1 and {dense[1]:.0f} ms with Scandal.</p>
<h2 id="storage-taxi">NYC taxi on live Amazon S3</h2>
<p>November 2023 trips, one file per format. Each query returns a count and tip checksum.
The full scan reads all tips. The filter selects longer trips with fares between $20 and $100
and positive tips. LIMIT stops after 1,024 matches with identical tips.</p>
<p>{escape(taxi["label"])} · {revision(taxi)}. We discarded the first round and checked counts and sums.
Setup is excluded. Network conditions varied. A dash marks a missing remote baseline.</p>"""
    for store, title in [("s3", "Live S3"), ("local", "Local mirror")]:
        rows = []
        for key, stores in taxi["data"]["samples"].items():
            h, f = key.split("-")
            for i, name in enumerate(["Full", "Filtered", "Limit"]):
                a, b = stores[store][i]
                rows.append([f"{HOSTS[h]} · {FORMATS[f]}", name, "—" if a is None else spread(a), spread(b)])
        body += table(
            f"{title} · median ms and range over {taxi['rounds'] - 1} rounds",
            ["Reader", "Query", "Native or Vortex v1", "Scandal + rules"],
            rows,
        )
    body += links(
        ("Taxi run", taxi["source"]),
        ("DataFusion filter CSV", taxi["directory"] + "/" + taxi["data"]["files"]["s3/selective/DF"]),
        ("DuckDB LIMIT CSV", taxi["directory"] + "/" + taxi["data"]["files"]["s3/limit/DuckDB"]),
        ("All samples", "https://github.com/spiraldb/scandal/tree/develop/docs/" + taxi["directory"]),
    )
    body += f"""<h2 id="storage-work">What changed in the requests?</h2>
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
    body += """<p>Compare the request counts with peak concurrency. Identical byte counts can hide very
different schedules. These runs let the readers choose their own levels of concurrency.</p>"""
    body += links(
        ("Simulated run", work["source"]), ("Latency sweep", "benchmark-archive.html#storage-latency")
    )
    return Study(
        "storage",
        "Read from S3",
        finding,
        "What changes on S3?",
        body,
        {
            "DataFusion": "storage-taxi",
            "DuckDB": "storage-taxi",
            "Vortex": "storage-taxi",
            "Parquet": "storage-work",
        },
        revision(taxi).split()[0],
    )

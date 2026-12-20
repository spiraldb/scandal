"""Paired studies of a single deterministic table, separate from SQL publication runs."""

import csv
import hashlib
import json
from collections import defaultdict
from statistics import median

from measurements import DOCS, positive, require
from pages import (
    REPO,
    Pair,
    Study,
    comparison,
    disclosure,
    links,
    profile,
    spread,
    table,
)

RUN = "measurements/xeon-badb4406-studies"
FOLDER = DOCS / RUN
READERS = {"native": "Native", "scandal": "Scandal"}
FORMATS = ("parquet", "vortex")
ROUNDS = set(range(1, 10))


def verify_files():
    meta = json.loads((FOLDER / "manifest.json").read_text())
    expected = {path.name for path in FOLDER.iterdir() if path.is_file() and path.name != "manifest.json"}
    require(set(meta["files"]) == expected, "study manifest does not cover all files")
    require(meta["base_revision"].startswith("badb4406"), "review study labels for the new revision")
    for name, digest in meta["files"].items():
        require(
            hashlib.sha256((FOLDER / name).read_bytes()).hexdigest() == digest,
            f"changed study measurement {name}",
        )


def trials():
    df = defaultdict(dict)
    duck = defaultdict(dict)
    with (FOLDER / "datafusion.csv").open() as stream:
        for r in csv.DictReader(stream):
            key = tuple(r[k] for k in ("format", "query", "layout", "storage", "reader", "pass"))
            i = int(r["round"])
            expected = {"filter": 8192, "sum": 1, "fresh": 1024, "stale": 1024}.get(r["query"], 524288)
            require(int(r["rows"]) == expected and i not in df[key], f"invalid study sample {key}")
            require(0 < int(r["plan_us"]) <= int(r["first_us"]) <= int(r["total_us"]), "timers out of order")
            if r["storage"] == "capped":
                require(int(r["peak"]) <= 4, "request cap exceeded")
            df[key][i] = r
    with (FOLDER / "duckdb.csv").open() as stream:
        for r in csv.DictReader(stream):
            i = int(r["round"])
            key = r["format"], r["reader"]
            require(i not in duck[key] and int(r["sum"]) == 2611078018, "invalid DuckDB sample")
            duck[key][i] = positive(int(r["elapsed_us"]) / 1000)
    readers = {*READERS, "pushdown"}
    require(
        set(duck) == {(fmt, r) for fmt in FORMATS for r in readers}
        and all(set(v) == ROUNDS | {0} for v in duck.values()),
        "incomplete DuckDB run",
    )
    cases = {(f, q, "clustered", "local") for f in FORMATS for q in ("narrow", "wide", "sum")}
    cases.update(
        (f, "filter", layout, mode)
        for f in FORMATS
        for layout in ("clustered", "scattered", "skewed")
        for mode in ("free", "capped")
        if layout != "skewed" or f == "parquet"
    )
    cases.update(("parquet", q, "skewed", "capped") for q in ("fresh", "stale"))
    expected_keys = {
        (*case, reader, phase)
        for case in cases
        for reader in (readers if case[1] == "sum" else READERS)
        for phase in ("first", "repeat")
    }
    require(
        set(df) == expected_keys and all(set(v) == ROUNDS for v in df.values()), "incomplete DataFusion run"
    )
    return dict(df), dict(duck)


def samples(df, fmt, reader, query, layout="clustered", storage="local", phase="repeat"):
    return df[fmt, query, layout, storage, reader, phase].values()


def times(group, *fields):
    return [sum(int(r[k + "_us"]) for k in fields) / 1000 for r in group]


def sources(*extra):
    method = """<p>DataFusion 56 · four workers · warm filesystem · nine rounds with rotating reader order.
Each session runs the query twice. Timers include SQL planning and batch collection.
We checked each projected value, qualifying ID and row count, or the exact sum.</p>
<p>One file per format unless specified. Parquet has 16 row groups of 32,768 rows, dictionary
encoding, page indexes and no compression codec. DataFusion enables pruning, page indexes,
filter pushdown and filter reordering. The Vortex baseline uses upstream v1.</p>
<p>Scandal base badb4406 with benchmark changes · Intel Xeon · four pinned cores.
Ranges are the observed minimum and maximum.</p>"""
    return disclosure("Method and reader settings", method, anchor="method") + links(
        ("DataFusion CSV", RUN + "/datafusion.csv"), *extra, ("Run manifest", RUN + "/manifest.json")
    )


def projection(df):
    pairs, phases = [], []
    for fmt in FORMATS:
        for query, width in (("narrow", 2), ("wide", 8)):
            for phase, label in (("first", "Setup + first"), ("repeat", "Repeat")):
                groups = [samples(df, fmt, r, query, phase=phase) for r in READERS]
                fields = ("setup", "total") if phase == "first" else ("total",)
                a, b = [times(g, *fields) for g in groups]
                pairs.append(Pair(f"{fmt.title()} · {width} cols", label, a, b, "DataFusion " + fmt.title()))
                if phase == "first":
                    for reader, group in zip(
                        ("Native" if fmt == "parquet" else "Vortex v1", "Scandal"), groups, strict=True
                    ):
                        phases.append(
                            [
                                f"{fmt.title()} · {width} cols · {reader}",
                                *(
                                    f"{median(times(group, k)):.2f}"
                                    for k in ("setup", "plan", "first", "total")
                                ),
                                spread(times(group, *fields)),
                            ]
                        )
    overview = comparison(pairs, "Projection", "Session")
    body = '<div id="repeat">' + overview + "</div>"
    body += """<p>Setup includes session creation and registration. Repeat includes only the second query.
Both use warm files and known paths. Each column is a 64-bit integer.</p>
<h2 id="first">First query breakdown</h2>"""
    body += table(
        "Median ms · plan, first nonempty batch and end are cumulative from SQL submission",
        ["Reader", "Setup", "Plan", "First batch", "End", "Setup + end"],
        phases,
    )
    body += """<p>Setup + end is the median of per-round totals. Scandal spends more time on Parquet
registration here. Check which work the two providers defer to planning before attributing the gap.</p>"""
    return Study(
        "projection",
        "Column projection",
        "DataFusion 56 · 524,288 rows · warm local file · 9 rounds",
        overview,
        body + sources(),
        "DataFusion Parquet Vortex",
    )


def aggregate(df, duck):
    pairs, controls, phases = [], [], []
    execution = {}
    for host in ("DataFusion", "DuckDB"):
        for fmt in FORMATS:
            groups = []
            for reader in ("native", "pushdown", "scandal"):
                if host == "DataFusion":
                    runs = samples(df, fmt, reader, "sum")
                    values = times(runs, "total")
                    if reader != "native":
                        after = [(int(r["total_us"]) - int(r["plan_us"])) / 1000 for r in runs]
                        execution[fmt, reader] = median(after)
                        phases.append(
                            [
                                fmt.title() + " · " + ("scan SUM" if reader == "pushdown" else "host SUM"),
                                spread(times(runs, "plan")),
                                spread(after),
                            ]
                        )
                else:
                    values = [duck[fmt, reader][i] for i in sorted(ROUNDS)]
                groups.append(values)
            _, on, off = map(median, groups)
            pairs.append(Pair(host, fmt.title(), groups[0], groups[1], host + " " + fmt.title()))
            controls.append([host + " · " + fmt.title(), *map(spread, groups), f"{on / off:.2f}×"])
    overview = comparison(pairs)
    note = profile(
        f"Parquet SUM after planning · {execution['parquet', 'pushdown']:.2f} ms in Scandal vs "
        f"{execution['parquet', 'scandal']:.2f} ms when DataFusion sums Scandal’s output.",
        "DataFusion Parquet",
    )
    vortex = profile(
        "Compare SUM in Scandal and Vortex v1. Both DuckDB plans push it into the scan.", "DuckDB Vortex"
    )
    caption = "<code>SUM(payload)</code> · 524,288 integers · warm file · 9 rounds · excludes setup"
    body = (
        overview
        + """<p>Scandal computes SUM in the scan. The baseline uses native Parquet or Vortex v1.
All results matched 2,611,078,018. Compare within each row.</p>
<h2 id="datafusion">Pushdown controls</h2>"""
    )
    body += table(
        "Median ms and range · last column compares the two Scandal paths",
        ["Engine and format", "Baseline", "Pushed", "Host SUM", "Pushed ÷ host"],
        controls,
    )
    body += """<p>We time the second DataFusion query in each new session. Only the aggregate rule changes.
DuckDB reuses a database per reader. Its control disables the optimizer extension, which can
also affect other planning decisions.</p>"""
    body += (
        table(
            "DataFusion · measured intervals in ms · median and range",
            ["Scandal path", "Plan", "Plan ready to end"],
            phases,
        )
        + note
    )
    body += "<p>Time the partial sums and final combination separately to locate the difference.</p>" + vortex
    body += disclosure(
        "Query and plan checks",
        """<pre><code>SELECT SUM(payload) FROM events</code></pre>
<p>DataFusion combines partial sums from ScandalAggExec. DuckDB’s pushed plans contain
the sum in the scan. The Vortex v1 baseline in DuckDB also pushes down SUM.
DuckDB 2.0 times through result materialization and excludes value extraction.</p>""",
        anchor="duckdb",
    )
    return Study(
        "aggregate",
        "Aggregate pushdown",
        caption,
        overview + note,
        body
        + sources(
            ("DuckDB CSV", RUN + "/duckdb.csv"),
            ("DataFusion plans", RUN + "/datafusion.txt"),
            ("DuckDB plans", RUN + "/duckdb.txt"),
        ),
        "DataFusion DuckDB Parquet Vortex",
    )


def locality(df, history):
    pairs, rows = [], []
    work = {}
    for fmt in FORMATS:
        for layout in ("clustered", "scattered"):
            groups = [samples(df, fmt, r, "filter", layout, "capped") for r in READERS]
            a, b = [times(g, "total") for g in groups]
            pairs.append(Pair(fmt.title(), layout.title(), a, b, "DataFusion " + fmt.title()))
            for reader, group in zip(
                ("Native" if fmt == "parquet" else "Vortex v1", "Scandal"), groups, strict=True
            ):
                sample = sorted(group, key=lambda r: int(r["total_us"]))[4]
                work[fmt, layout, reader] = sample
                rows.append(
                    [
                        fmt.title() + " · " + reader,
                        layout.title(),
                        sample["gets"],
                        f"{int(sample['bytes']) / 1e6:.2f}",
                        spread(times(group, "total")),
                    ]
                )
    overview = comparison(pairs, "Format", "Matches")
    native, scandal = (work["parquet", "scattered", r] for r in ("Native", "Scandal"))
    require(native["bytes"] == scandal["bytes"], "review the Parquet byte comparison")
    overview += (
        f'<p class="note" data-match="DataFusion Parquet">Scattered Parquet · {int(native["bytes"]) / 1e6:.2f} MB each · '
        f"{native['gets']} GETs with native Parquet vs {scandal['gets']} with Scandal.</p>"
    )
    caption = "DataFusion · 8,192 of 524,288 rows · simulated 5 ms · 4 requests at once · repeat"
    body = '<div id="work">' + overview + "</div>"
    body += """<pre><code>SELECT id, payload FROM events WHERE id &lt; 8192</code></pre>
<p>Matches occupy the first 8,192 positions or every 64th position. Reordering changes
encoding and pruning opportunities. Storage shares 100 MiB/s with a 512 KiB burst.</p>"""
    body += table(
        "Requests in the median trial · second query · setup excluded",
        ["Reader", "Matches", "GET", "MB requested", "ms and range"],
        rows,
    )
    body += """<p>GET counts and bytes describe logical reads on the simulated store.</p>"""
    body += links(("Vary the request cap", "benchmark-budget.html"))
    return Study(
        "locality",
        "Filter locality",
        caption,
        overview,
        body + sources() + disclosure("Earlier Parquet experiment", history, anchor="history"),
        "DataFusion Parquet Vortex",
    )


def budget(df):
    pairs, startup, setup = [], [], {}
    for layout, label in (("scattered", "1 file"), ("skewed", "33 files")):
        for mode, limit in (("capped", "4 requests"), ("free", "No cap")):
            groups = [samples(df, "parquet", r, "filter", layout, mode) for r in READERS]
            a, b = [times(g, "total") for g in groups]
            pairs.append(Pair("Parquet · " + label, limit, a, b, "DataFusion Parquet"))
            if layout == "skewed":
                first = [samples(df, "parquet", r, "filter", layout, mode, "first") for r in READERS]
                for reader, group in zip(READERS.values(), first, strict=True):
                    setup[mode, reader] = median(times(group, "setup"))
                    startup.append(
                        [
                            limit + " · " + reader,
                            *(
                                spread(times(group, *fields))
                                for fields in (("setup",), ("total",), ("setup", "total"))
                            ),
                        ]
                    )
    for mode, limit in (("capped", "4 requests"), ("free", "No cap")):
        a, b = [times(samples(df, "vortex", r, "filter", "scattered", mode), "total") for r in READERS]
        pairs.append(Pair("Vortex · 1 file", limit, a, b, "DataFusion Vortex"))
    overview = comparison(pairs, "Layout", "Store limit")
    overview += profile(
        f"Setup for 33 files at the four-request cap took {setup['capped', 'Scandal']:.1f} ms with Scandal "
        f"and {setup['capped', 'Native']:.1f} ms with native Parquet.",
        "DataFusion Parquet",
    )
    caption = "DataFusion · scattered matches · simulated 5 ms · 100 MiB/s · second query only"
    body = """<div id="locality"></div><p>Both readers share the same request limit per run.
Removing it leaves each reader’s own concurrency limits in place. The store allows a 512 KiB burst.</p>"""
    for fmt in FORMATS:
        body += f'<h2 id="{fmt}">{fmt.title()}</h2>'
        rows = []
        for layout in ("clustered", "scattered", "skewed"):
            if layout == "skewed" and fmt == "vortex":
                continue
            for reader in READERS:
                cells = []
                for mode in ("capped", "free"):
                    group = samples(df, fmt, reader, "filter", layout, mode)
                    middle = sorted(group, key=lambda r: int(r["total_us"]))[4]
                    cells.extend([spread(times(group, "total")), middle["peak"]])
                name = "Scandal" if reader == "scandal" else ("Native" if fmt == "parquet" else "Vortex v1")
                rows.append([("33 files" if layout == "skewed" else layout.title()) + " · " + name, *cells])
        body += table(
            "Median ms and range · peak requests in the median trial",
            ["Layout", "Cap 4", "Peak", "No cap", "Peak"],
            rows,
        )
    body += """<p>Each filter returns the same 8,192 IDs. The single-file layouts place matches together
or every 64 rows. The 33-file layout scatters them. Setup is excluded above.</p>
<h2 id="directory">File selection and setup</h2>"""
    body += table(
        "33 files · 8,192 matches · median ms and range",
        ["Store limit · reader", "Setup", "First", "Setup + first"],
        startup,
    )
    body += """<p>For <code>id &lt; 1024</code> the host supplies one file using exact bounds or all 33 using
conservative bounds. The large file holds 75% of the rows and all matches. The other files
add an unused nullable field. The timer excludes catalog access.</p>"""

    rows = []
    for q, case in [("fresh", "Exact"), ("stale", "Stale")]:
        for reader, label in READERS.items():
            first = samples(df, "parquet", reader, q, "skewed", "capped", "first")
            rows.append(
                [
                    case + " · " + label,
                    f"{median(times(first, 'setup')):.1f}",
                    f"{median(times(first, 'total')):.1f}",
                    spread(times(first, "setup", "total")),
                    f"{median(times(samples(df, 'parquet', reader, q, 'skewed', 'capped'), 'total')):.1f}",
                ]
            )
    body += table(
        "Parquet · four-request cap · median ms", ["Bounds", "Setup", "First", "Setup + first", "Repeat"], rows
    )
    body += profile("Break down the cost of registering 33 Parquet files in Scandal before the first query.")
    return Study(
        "budget", "Request concurrency", caption, overview, body + sources(), "DataFusion Parquet Vortex"
    )


def delete_layouts():
    lines = (FOLDER / "deletes.txt").read_text().splitlines()
    require(len(lines) == 8, "missing delete layout samples")
    samples = {}
    for header, summary in zip(lines[::2], lines[1::2], strict=True):
        values = json.loads(header.removeprefix("samples_ms="))
        r = dict(token.split("=", 1) for token in summary.split()[1:])
        require(
            len(values) == 5
            and r["rows"] == "524288"
            and r["delete_pct"] == "50"
            and abs(median(values) - float(r["median_ms"])) < 0.001,
            "inconsistent deletes",
        )
        samples[r["layout"], r["reader"]] = (r, values)
    rows = []
    for layout in ("contiguous", "alternating"):
        base, b = samples[layout, "native-post-filter"]
        scan, s = samples[layout, "scandal-iceberg"]
        require(base["id_sum"] == scan["id_sum"], "inconsistent surviving IDs")
        rows.append([layout.title(), spread(b), spread(s), f"{int(scan['bytes']) / 1e6:.1f}"])
    return (
        """<h2 id="deletes">Position deletes</h2>
<p>Separate Parquet test · base badb4406. The parquet-rs control decodes projected columns before filtering. Only contiguous deletes cover entire row groups.</p>"""
        + table(
            "Local files · 50% deleted · median ms and range · Scandal MB from final trial",
            ["Positions", "Post-filter", "Scandal", "MB"],
            rows,
        )
        + """<p>Eight generated Parquet files, 1,048,576 rows, four pinned cores.
One warmup and five trials, control first. We checked the surviving count and ID sum
between readers for each layout. Neither side includes SQL planning or catalog setup.</p>"""
        + links(
            ("Trials", RUN + "/deletes.txt"),
            ("Run manifest", RUN + "/manifest.json"),
            ("Reproduce", REPO + "benchmarks/scan-study.md"),
        )
    )

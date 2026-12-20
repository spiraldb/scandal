"""Paired studies of a single deterministic table, separate from SQL publication runs."""

import csv
import hashlib
import json
from collections import defaultdict
from statistics import median

from measurements import DOCS, positive, require
from pages import REPO, Study, links, spread, table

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
    return """<h2 id="method">Conditions</h2>
<p>Scandal based on badb4406 with the benchmark changes in this report. Intel Xeon, four pinned
physical cores, four workers. Nine rounds, rotating reader order. The filesystem was warm.
We checked every projected value, unique ID and row count, or the exact sum for aggregates.
Ranges show the minimum and maximum across rounds.</p>""" + links(
        ("DataFusion CSV", RUN + "/datafusion.csv"),
        *extra,
        ("Run manifest", RUN + "/manifest.json"),
        ("Reproduce", REPO + "benchmarks/scan-study.md"),
    )


def projection(df):
    body = """<p>We gave each reader a single file with 524,288 rows and eight integer columns.
No filters, limits or aggregates. A narrow scan reads two columns. A wide scan reads all eight.
Both produce Arrow batches in DataFusion 56.</p>
<h2 id="repeat">Reading the same file twice</h2>
<p>We timed the second query in each session, including planning. Parquet uses the DataFusion
reader with pruning and filter pushdown enabled. Vortex uses upstream v1. Scandal uses its defaults.</p>"""
    rows = []
    phases = []
    for fmt in FORMATS:
        for query in ("narrow", "wide"):
            rows.append(
                [
                    fmt.title() + " · " + query,
                    *(spread(times(samples(df, fmt, r, query), "total")) for r in READERS),
                ]
            )
        for reader, label in READERS.items():
            first = samples(df, fmt, reader, "narrow", phase="first")
            phases.append(
                [
                    fmt.title() + " · " + label,
                    *(f"{median(times(first, k)):.2f}" for k in ("setup", "plan", "first", "total")),
                    spread(times(first, "setup", "total")),
                ]
            )
    body += table("Second query · median ms and range", ["Projection", "Baseline", "Scandal"], rows)
    body += """<h2 id="first">What if you run just one query?</h2>
<p>On Parquet, Scandal’s second narrow query had a lower median, but creating the session
and registering the file took longer. Including that setup changes which reader finishes first.</p>"""
    body += table(
        "First narrow query · median ms",
        ["Reader", "Setup", "Plan", "First batch", "End", "Setup + end"],
        phases,
    )
    body += """<p>Plan, first nonempty batch and end all start at SQL submission. They overlap.
The final column takes the median of each round’s combined time. Each round opens a new
session with known paths. This does not measure a cold disk or directory discovery.</p>"""
    return Study(
        "projection",
        "Read a whole file",
        "Scandal’s second narrow Parquet query was quicker. Including setup reversed the result.",
        "What does a plain scan cost?",
        body + sources(),
        {"DataFusion": "", "Parquet": "first", "Vortex": "repeat"},
    )


def aggregate(df, duck):
    body = """<p>Moving a sum into the scan lowered the median for DuckDB on Parquet and raised it
for DataFusion on the same file. The effect was smaller in DuckDB on Vortex. Several ranges overlap.</p>
<pre><code>SELECT SUM(payload) FROM events</code></pre>
<p>We ran this against the same 524,288 integers in two file formats. The plans confirm that
each adapter pushed the sum into Scandal when enabled. Every execution returned 2,611,078,018.</p>"""
    for host in ("DataFusion", "DuckDB"):
        body += f'<h2 id="{host.lower()}">{host}</h2>'
        rows = []
        for fmt in FORMATS:
            cells = []
            for r in ("native", "pushdown", "scandal"):
                values = (
                    times(samples(df, fmt, r, "sum"), "total")
                    if host == "DataFusion"
                    else [duck[fmt, r][i] for i in sorted(ROUNDS)]
                )
                cells.append(spread(values))
            rows.append([fmt.title(), *cells])
        body += table(
            "Median ms and range · baseline is native Parquet or Vortex v1",
            ["File", "Baseline", "Scandal with pushdown", "Control without pushdown"],
            rows,
        )
        if host == "DataFusion":
            body += """<p>DataFusion 56 runs a second query in each new session. We added only the aggregate
pushdown rule. Scandal produced partial sums and DataFusion combined them.</p>"""
        else:
            body += """<p>DuckDB 2.0 reuses one database per reader after warmup. We registered Scandal’s optimizer
extension for the pushdown case. The aggregate disappeared from the host plan. The extension can
also change other planning decisions.</p>"""
    body += """<p>Compare within each row. The hosts have different setup, result collection and
optimizer paths. This tests a single sum, with no grouping or filtering.</p>"""
    return Study(
        "aggregate",
        "Push down a sum",
        "Pushing SUM into Scandal saved time in DuckDB on Parquet and cost time in DataFusion on the same file.",
        "Who benefits from SUM pushdown?",
        body
        + sources(
            ("DuckDB CSV", RUN + "/duckdb.csv"),
            ("DataFusion plans", RUN + "/datafusion.txt"),
            ("DuckDB plans", RUN + "/duckdb.txt"),
        ),
        {"DataFusion": "datafusion", "DuckDB": "duckdb", "Parquet": "", "Vortex": ""},
    )


def locality(df, history):
    body = """<p>Each query found the same 8,192 IDs. Both Parquet readers requested about
16 times as many bytes when the matches were spread throughout the file.
They requested the same number of bytes as each other, yet took different amounts of time.</p>
<pre><code>SELECT id, payload FROM events WHERE id &lt; 8192</code></pre>
<p>We wrote 524,288 rows in two orders. In one file all matches came first. In the other,
one row in every 64 matched. Reordering can change both compression and pruning.</p>
<h2 id="work">How much data did each reader request?</h2>
<p>DataFusion on simulated storage, with 5 ms per request, a four-request limit
and 100 MiB/s shared bandwidth. Setup is excluded. We report the second query in each session.</p>"""
    results = []
    for fmt in FORMATS:
        for reader, label in READERS.items():
            for layout in ("clustered", "scattered"):
                trials = samples(df, fmt, reader, "filter", layout, "capped")
                mid = sorted(trials, key=lambda r: int(r["total_us"]))[4]
                name = label if fmt == "parquet" or reader == "scandal" else "Vortex v1"
                results.append(
                    (
                        fmt.title() + " · " + name,
                        layout.title(),
                        mid["gets"],
                        int(mid["bytes"]),
                        spread(times(trials, "total")),
                    )
                )
    maximum = max(row[3] for row in results)
    body += table(
        "Median ms and range · GETs and decimal MB in the median trial · bars start at zero",
        ["Reader", "Matches", "GET", "MB requested", "Time"],
        [
            [
                name,
                layout,
                gets,
                f'{size / 1e6:.2f}<span aria-hidden="true" class="volume" style="--width:{size / maximum:.2%}"></span>',
                elapsed,
            ]
            for name, layout, gets, size, elapsed in results
        ],
    )
    body += """<p>On scattered Vortex data, Scandal requested more bytes in more GETs and still
finished sooner. The totals alone cannot explain the difference.</p>"""
    body += links(("Vary the concurrency limit", "benchmark-budget.html"))
    return Study(
        "locality",
        "Filter rows",
        "Both Parquet readers requested 0.44 MB with adjacent matches and 7.11 MB with the same IDs scattered.",
        "Does row order matter?",
        body + sources() + history,
        {"DataFusion": "work", "Parquet": "", "Vortex": "work"},
    )


def budget(df):
    body = """<p>A request limit made little difference on a single scattered Parquet file in this
run. On the same rows spread over 33 files, both readers took longer under the limit.</p>
<pre><code>SELECT id, payload FROM events WHERE id &lt; 8192</code></pre>
<p>We simulated 5 ms per request and 100 MiB/s shared bandwidth over local files in DataFusion.
Both readers faced the same four-request cap. We then removed the external cap while
keeping the latency and bandwidth unchanged. The transfer model allows a 512 KiB burst.</p>
<h2 id="locality">One file or many?</h2>
<p>We wrote the same 524,288 rows twice. The 8,192 matches either occupy the start of
the file or occur every 64 rows. The 33-file case uses the same scattered order.
<a href="benchmark-locality.html">See the effect of row order on bytes read.</a></p>"""
    for fmt, layouts in [
        ("parquet", ["clustered", "scattered", "skewed"]),
        ("vortex", ["clustered", "scattered"]),
    ]:
        body += f'<h3 id="{fmt}">{fmt.title()}</h3>'
        rows = []
        for layout in layouts:
            for reader, label in READERS.items():
                capped = samples(df, fmt, reader, "filter", layout, "capped")
                free = samples(df, fmt, reader, "filter", layout, "free")
                middle = sorted(capped, key=lambda r: int(r["total_us"]))[4]
                peak = sorted(free, key=lambda r: int(r["total_us"]))[4]["peak"]
                case = "33 files" if layout == "skewed" else layout.title()
                rows.append(
                    [
                        case + " · " + label,
                        spread(times(capped, "total")),
                        middle["gets"],
                        f"{int(middle['bytes']) / 1e6:.2f}",
                        spread(times(free, "total")),
                        peak,
                    ]
                )
        body += table(
            "Second query · ms and range · GETs and MB at the cap · peak without the cap",
            ["Layout", "Cap 4", "GET", "MB", "Uncapped", "Peak"],
            rows,
        )
    body += """<p>GETs, requested decimal MB and peak concurrent requests come from the corresponding
median-time execution. Setup is excluded. Native means DataFusion Parquet or upstream Vortex v1.
The CSV also records HEAD requests.</p>
<h2 id="directory">What does stale partition information cost?</h2>
<p>The skewed directory has one large file holding 75% of the scattered rows and 32 small files.
The small files add a nullable column. We read only the two unchanged fields. We tightened
the predicate to <code>id &lt; 1024</code>. All matches are in the large file.</p>
<p>With exact lower bounds the host passes just that file to the reader. To model stale
but safe bounds, the host assumes every file could contain ID zero and passes all 33.
This models the resulting file list, without a catalog service.</p>"""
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
    body += """<p>For Scandal much of the extra work shows up during registration. Timing only the repeat
would hide it. The first run includes SQL planning through the final batch.</p>"""
    return Study(
        "budget",
        "Limit remote reads",
        "A four-request cap mattered much more across 33 files than on one file in a storage simulation.",
        "What if we cap concurrent reads?",
        body + sources(),
        {"DataFusion": "", "Vortex": "vortex", "Parquet": "parquet"},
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
        """<h2 id="deletes">Does it matter which half was deleted?</h2>
<p>In a separate experiment at badb4406, Scandal read nearly twice as many bytes
when every other row was deleted as when whole row groups could be skipped.
The control reads all projected columns with parquet-rs and filters afterwards.</p>"""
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

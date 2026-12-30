"""Validate benchmark results and render the Markdown reference and README tables."""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from statistics import geometric_mean

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
DEFAULT_DATA = Path(__file__).resolve().parent / "results.json"
PARITY_BAND = 0.03

BENCH_START = "<!-- BEGIN:BENCHMARKS -->"
BENCH_END = "<!-- END:BENCHMARKS -->"

RECORD_REQUIRED = frozenset(
    {
        "suite",
        "host",
        "format",
        "query",
        "baseline_wall_ms",
        "scandal_wall_ms",
        "baseline_cpu_ms",
        "scandal_cpu_ms",
        "runs",
    }
)
RECORD_OPTIONAL = frozenset({"baseline", "group", "note"})
RUN_ALLOWED = frozenset({"date", "revision", "hardware", "workers", "notes"})
TOP_ALLOWED = frozenset({"schema_version", "run", "not_applicable", "records"})
NA_ALLOWED = frozenset({"suite", "host", "format", "reason"})


SQL_PAIRS = tuple(
    (host, fmt) for host in ("DataFusion", "DuckDB") for fmt in ("Parquet", "Vortex", "Lance")
)


@dataclass(frozen=True)
class SuiteSpec:
    title: str
    pairs: tuple[tuple[str, str], ...]

    @property
    def hosts(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(h for h, _ in self.pairs))

    @property
    def formats(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(f for _, f in self.pairs))


SUITE_BY_ID = {
    "tpch-sf10": SuiteSpec("TPC-H SF10", SQL_PAIRS + (("Polars", "Parquet"),)),
    "clickbench": SuiteSpec("ClickBench (100M rows)", SQL_PAIRS),
    "tpcds-sf10": SuiteSpec("TPC-DS SF10", SQL_PAIRS),
    "tpch-object-store": SuiteSpec("TPC-H SF10 (simulated)", (("Polars", "Parquet"),)),
    "iceberg-local": SuiteSpec("Iceberg (local)", (("DataFusion", "Iceberg"),)),
    "iceberg-object-store": SuiteSpec("Iceberg (simulated)", (("DataFusion", "Iceberg"),)),
    "delta-local": SuiteSpec("Delta (local)", (("DataFusion", "Delta"),)),
    "delta-object-store": SuiteSpec("Delta (simulated)", (("DataFusion", "Delta"),)),
}

DEFAULT_BASELINES: dict[tuple[str, str], str] = {
    ("DataFusion", "Parquet"): "DataFusion Parquet",
    ("DataFusion", "Vortex"): "Vortex DataFusion",
    ("DataFusion", "Lance"): "Lance DataFusion",
    ("DataFusion", "Iceberg"): "Apache Iceberg Rust",
    ("DataFusion", "Delta"): "delta-rs",
    ("DuckDB", "Parquet"): "DuckDB read_parquet",
    ("DuckDB", "Vortex"): "Vortex DuckDB",
    ("DuckDB", "Lance"): "Lance DuckDB",
    ("Polars", "Parquet"): "Polars Parquet",
}


@dataclass(frozen=True)
class Record:
    suite: str
    host: str
    format: str
    query: str
    baseline: str
    baseline_wall_ms: float
    scandal_wall_ms: float
    baseline_cpu_ms: float
    scandal_cpu_ms: float
    runs: int
    group: str = ""
    note: str = ""

    @property
    def wall_speedup(self) -> float:
        return self.baseline_wall_ms / self.scandal_wall_ms

    @property
    def cpu_speedup(self) -> float:
        return self.baseline_cpu_ms / self.scandal_cpu_ms


@dataclass(frozen=True)
class RunMeta:
    date: str | None
    revision: str | None
    hardware: str | None
    workers: int | None
    notes: tuple[str, ...]


@dataclass(frozen=True)
class BenchmarkData:
    run: RunMeta
    not_applicable: dict[tuple[str, str, str], str]
    records: tuple[Record, ...]


GroupedRecords = dict[tuple[str, str, str], dict[str, list[Record]]]


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _positive_float(value: object, label: str) -> float:
    _require(
        isinstance(value, (int, float)) and not isinstance(value, bool),
        f"{label} must be a number",
    )
    number = float(value)
    _require(math.isfinite(number) and number > 0.0, f"{label} must be finite and > 0")
    return number


def _positive_int(value: object, label: str) -> int:
    _require(
        isinstance(value, int) and not isinstance(value, bool) and value > 0,
        f"{label} must be a positive integer",
    )
    return value


def _optional_str(value: object, label: str) -> str | None:
    if value is None:
        return None
    _require(isinstance(value, str), f"{label} must be a string or null")
    stripped = value.strip()
    return stripped or None


def load(path: Path = DEFAULT_DATA) -> BenchmarkData:
    raw = json.loads(path.read_text(encoding="utf-8"))
    return validate(raw)


def validate(raw: object) -> BenchmarkData:
    _require(isinstance(raw, dict), "benchmark data root must be a JSON object")
    extra_top = set(raw) - TOP_ALLOWED
    _require(not extra_top, f"unexpected top-level keys: {sorted(extra_top)}")
    _require(raw.get("schema_version") == 1, "schema_version must be 1")

    run_raw = raw.get("run", {})
    _require(isinstance(run_raw, dict), "run must be an object")
    extra_run = set(run_raw) - RUN_ALLOWED
    _require(not extra_run, f"unexpected run keys: {sorted(extra_run)}")
    workers_raw = run_raw.get("workers")
    workers = None if workers_raw is None else _positive_int(workers_raw, "run.workers")
    notes_raw = run_raw.get("notes", [])
    _require(isinstance(notes_raw, list), "run.notes must be a list of strings")
    notes = []
    for i, note in enumerate(notes_raw):
        _require(isinstance(note, str) and bool(note.strip()), f"run.notes[{i}] must be a non-empty string")
        notes.append(note.strip())
    run = RunMeta(
        date=_optional_str(run_raw.get("date"), "run.date"),
        revision=_optional_str(run_raw.get("revision"), "run.revision"),
        hardware=_optional_str(run_raw.get("hardware"), "run.hardware"),
        workers=workers,
        notes=tuple(notes),
    )

    na_raw = raw.get("not_applicable", [])
    _require(isinstance(na_raw, list), "not_applicable must be a list")
    not_applicable: dict[tuple[str, str, str], str] = {}
    for i, entry in enumerate(na_raw):
        _require(isinstance(entry, dict), f"not_applicable[{i}] must be an object")
        _require(set(entry) <= NA_ALLOWED, f"unexpected keys in not_applicable[{i}]")
        _require({"suite", "host", "format", "reason"} <= set(entry), f"incomplete not_applicable[{i}]")
        suite_id = entry["suite"]
        _require(suite_id in SUITE_BY_ID, f"unknown suite {suite_id!r} in not_applicable[{i}]")
        spec = SUITE_BY_ID[suite_id]
        host = entry["host"]
        fmt = entry["format"]
        _require(isinstance(host, str) and host in spec.hosts, f"invalid host {host!r} for suite {suite_id!r}")
        _require(isinstance(fmt, str) and fmt in spec.formats, f"invalid format {fmt!r} for suite {suite_id!r}")
        _require((host, fmt) in spec.pairs, f"pair {(host, fmt)!r} not valid for suite {suite_id!r}")
        reason = entry["reason"]
        _require(isinstance(reason, str) and bool(reason.strip()), f"not_applicable[{i}].reason must be non-empty")
        key = (suite_id, host, fmt)
        _require(key not in not_applicable, f"duplicate not_applicable entry for {key}")
        not_applicable[key] = reason.strip()

    records_raw = raw.get("records")
    _require(isinstance(records_raw, list), "records must be a list")
    seen: set[tuple[str, str, str, str, str]] = set()
    group_slugs: dict[tuple[str, str, str], dict[str, str]] = {}
    records: list[Record] = []
    for i, item in enumerate(records_raw):
        _require(isinstance(item, dict), f"records[{i}] must be an object")
        keys = set(item)
        missing = RECORD_REQUIRED - keys
        _require(not missing, f"records[{i}] missing required fields: {sorted(missing)}")
        extra = keys - (RECORD_REQUIRED | RECORD_OPTIONAL)
        _require(not extra, f"records[{i}] has unexpected fields: {sorted(extra)}")

        suite_id = item["suite"]
        _require(isinstance(suite_id, str) and suite_id in SUITE_BY_ID, f"records[{i}].suite {suite_id!r} is unknown")
        spec = SUITE_BY_ID[suite_id]
        host = item["host"]
        fmt = item["format"]
        _require(isinstance(host, str) and host in spec.hosts, f"records[{i}].host {host!r} not valid for {suite_id}")
        _require(isinstance(fmt, str) and fmt in spec.formats, f"records[{i}].format {fmt!r} not valid for {suite_id}")
        _require((host, fmt) in spec.pairs, f"records[{i}] pair {(host, fmt)!r} not valid for {suite_id}")
        _require(
            (suite_id, host, fmt) not in not_applicable,
            f"records[{i}] conflicts with not_applicable entry for {(suite_id, host, fmt)}",
        )
        query = item["query"]
        _require(isinstance(query, str) and bool(query.strip()), f"records[{i}].query must be a non-empty string")
        query = query.strip()

        baseline_override = _optional_str(item.get("baseline"), f"records[{i}].baseline")
        baseline = baseline_override or DEFAULT_BASELINES.get((host, fmt), f"{host} {fmt}")
        group = _optional_str(item.get("group"), f"records[{i}].group") or ""
        note = _optional_str(item.get("note"), f"records[{i}].note") or ""

        key = (suite_id, host, fmt, group, query)
        _require(key not in seen, f"duplicate record for {key}")
        seen.add(key)

        slug = slugify(group)
        slug_map = group_slugs.setdefault((suite_id, host, fmt), {})
        prev = slug_map.get(slug)
        _require(prev is None or prev == group, f"group {group!r} anchor slug collides with {prev!r}")
        slug_map[slug] = group

        records.append(
            Record(
                suite=suite_id,
                host=host,
                format=fmt,
                query=query,
                baseline=baseline,
                baseline_wall_ms=_positive_float(item["baseline_wall_ms"], f"records[{i}].baseline_wall_ms"),
                scandal_wall_ms=_positive_float(item["scandal_wall_ms"], f"records[{i}].scandal_wall_ms"),
                baseline_cpu_ms=_positive_float(item["baseline_cpu_ms"], f"records[{i}].baseline_cpu_ms"),
                scandal_cpu_ms=_positive_float(item["scandal_cpu_ms"], f"records[{i}].scandal_cpu_ms"),
                runs=_positive_int(item["runs"], f"records[{i}].runs"),
                group=group,
                note=note,
            )
        )

    return BenchmarkData(run=run, not_applicable=not_applicable, records=tuple(records))


def classify(speedup: float) -> str:
    if speedup > 1.0 + PARITY_BAND:
        return "win"
    if speedup < 1.0 - PARITY_BAND:
        return "loss"
    return "parity"


def fmt_ms(value: float) -> str:
    if value >= 1000.0:
        return f"{value:,.0f}"
    if value >= 100.0:
        return f"{value:,.1f}"
    if value >= 10.0:
        return f"{value:,.2f}"
    return f"{value:,.3f}"


def fmt_speedup(value: float) -> str:
    return f"{value:.2f}×"


def slugify(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _group_records(records: tuple[Record, ...]) -> GroupedRecords:
    grouped: GroupedRecords = {}
    for rec in records:
        buckets = grouped.setdefault((rec.suite, rec.host, rec.format), {})
        buckets.setdefault(rec.group, []).append(rec)
    return grouped


INDEX = """# Benchmarks

{measurement}

Speedup is the baseline time divided by the ScanDAL time. Each cell is the
geometric mean of the query speedups for one suite and layout. A dash means
there was no measurement.

## Wall time speedup

{wall}

## CPU time speedup

{cpu}

## Query counts

Wall time speedups from 0.97× through 1.03× count as within 3%.

{counts}

## Ten lowest wall time speedups

{slow}

## Method

{notes}

[Reproduce a comparison](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md)

## Per-query results

{links}
"""


def table(headers, rows, numeric):
    def line(cells):
        return "| " + " | ".join(str(c).replace("|", r"\|").replace("\n", " ") for c in cells) + " |"

    alignment = ["---:" if i in numeric else "---" for i in range(len(headers))]
    return "\n".join([line(headers), line(alignment), *map(line, rows)])


def mean_speedup(records, metric):
    return fmt_speedup(geometric_mean(metric(r) for r in records))


def groups(grouped, host, fmt):
    return list(dict.fromkeys(g for suite in SUITE_BY_ID for g in grouped.get((suite, host, fmt), {})))


def summary(grouped, metric):
    pairs = dict.fromkeys(pair for spec in SUITE_BY_ID.values() for pair in spec.pairs)
    rows = []
    for host, fmt in pairs:
        buckets = [grouped.get((suite, host, fmt), {}) for suite in SUITE_BY_ID]
        for group in groups(grouped, host, fmt):
            label = f"{host} {fmt}" + (f" · {group}" if group else "")
            rows.append([label, *(mean_speedup(b[group], metric) if group in b else "—" for b in buckets)])
    headers = ["Engine and format", *(spec.title for spec in SUITE_BY_ID.values())]
    return table(headers, rows, range(1, len(headers)))


def counts(records):
    rows = []
    for suite, spec in SUITE_BY_ID.items():
        tally = Counter(classify(r.wall_speedup) for r in records if r.suite == suite)
        if tally:
            rows.append([spec.title, tally["win"], tally["parity"], tally["loss"]])
    rows.append(["Total", *(sum(row[i] for row in rows) for i in range(1, 4))])
    return table(["Suite", "Faster by more than 3%", "Within 3%", "Slower by more than 3%"], rows, range(1, 4))


def reason(r):
    if r.note:
        return r.note
    # docs/HOSTS.md, DuckDB planner interaction.
    if (r.suite, r.host, r.format) == ("tpcds-sf10", "DuckDB", "Parquet") and r.query in {
        "Q17", "Q25", "Q29", "Q72"
    }:
        return "DuckDB chooses a worse join order with ScanDAL’s estimates."
    return "—"


def index(data, grouped):
    run = data.run
    details = [
        run.date, run.hardware,
        f"{run.workers} workers" if run.workers else None,
        f"revision `{run.revision}`" if run.revision else None,
    ]
    slow = []
    for r in sorted(data.records, key=lambda r: r.wall_speedup)[:10]:
        suite = SUITE_BY_ID[r.suite].title + (f" · {r.group}" if r.group else "")
        slow.append([suite, r.host, r.format, r.query, fmt_speedup(r.wall_speedup), reason(r)])
    return INDEX.format(
        measurement=" · ".join(d for d in details if d),
        wall=summary(grouped, lambda r: r.wall_speedup),
        cpu=summary(grouped, lambda r: r.cpu_speedup),
        counts=counts(data.records),
        slow=table(["Suite", "Engine", "Format", "Query", "Wall speedup", "Reason"], slow, [4]),
        notes="\n\n".join(run.notes),
        links="\n".join(f"- [{spec.title}](benchmarks/{key}.md)" for key, spec in SUITE_BY_ID.items()),
    )


def suite_page(suite, spec, data, grouped):
    sections = [f"# {spec.title}", "[Benchmark summary and method](../benchmarks.md)"]
    for host, fmt in spec.pairs:
        key = suite, host, fmt
        buckets = grouped.get(key, {})
        sections.append(f"## {host} {fmt}")
        if not buckets:
            sections.append(data.not_applicable.get(key, "Pending measurement."))
            continue
        headers = ["Query", "Baseline wall (ms)", "ScanDAL wall (ms)", "Wall speedup",
                   "Baseline CPU (ms)", "ScanDAL CPU (ms)", "CPU speedup"]
        rows = []
        for group, records in buckets.items():
            for r in records:
                label = f"{group} · {r.query}" if group else r.query
                rows.append([label, fmt_ms(r.baseline_wall_ms), fmt_ms(r.scandal_wall_ms),
                             fmt_speedup(r.wall_speedup), fmt_ms(r.baseline_cpu_ms),
                             fmt_ms(r.scandal_cpu_ms), fmt_speedup(r.cpu_speedup)])
        baselines = dict.fromkeys(r.baseline for records in buckets.values() for r in records)
        sections.append("Baseline reader — " + ", ".join(baselines))
        sections.append(table(headers, rows, range(1, 7)))
    return "\n\n".join(sections) + "\n"


def _render_readme_block(data: BenchmarkData, grouped: GroupedRecords) -> str:
    def cells(host, fmt, group, suites):
        values = []
        for suite in suites:
            key = suite, host, fmt
            if key not in grouped and key not in data.not_applicable and (host, fmt) in SUITE_BY_ID[suite].pairs:
                values.append("pending")
            elif records := grouped.get(key, {}).get(group):
                values.append(mean_speedup(records, lambda r: r.wall_speedup))
            else:
                values.append("not measured")
        return values

    suites = ["tpch-sf10", "clickbench", "tpcds-sf10"]
    rows = [[f"{h} {f}", *cells(h, f, "", suites)] for h, f in SQL_PAIRS]
    sections = [table(["Engine & Format", "TPC-H SF10", "ClickBench", "TPC-DS SF10"], rows, range(1, 4))]

    sections.append("#### Polars (Parquet)")
    suites.insert(1, "tpch-object-store")
    headers = ["Engine", "TPC-H SF10 (local)", "TPC-H SF10 (simulated object store)", "ClickBench", "TPC-DS SF10"]
    rows = []
    for group in groups(grouped, "Polars", "Parquet") or [""]:
        label = f"Polars Parquet ({group})" if group else "Polars Parquet"
        rows.append([label, *cells("Polars", "Parquet", group, suites)])
    sections.append(table(headers, rows, range(1, 5)))

    for fmt in ("Iceberg", "Delta"):
        sections.append(f"#### {fmt} (DataFusion vs {DEFAULT_BASELINES['DataFusion', fmt]})")
        suites = [f"{fmt.lower()}-local", f"{fmt.lower()}-object-store"]
        rows = [
            [group or f"DataFusion {fmt}", *cells("DataFusion", fmt, group, suites)]
            for group in groups(grouped, "DataFusion", fmt) or [""]
        ]
        sections.append(table(["Table", "Local", "Simulated object store"], rows, [1, 2]))
    return "\n\n".join(sections)


def _replace_marked(text: str, replacement: str, label: str) -> str | None:
    has_start = BENCH_START in text
    has_end = BENCH_END in text
    if not has_start and not has_end:
        return None
    _require(has_start and has_end, f"mismatched benchmark markers in {label}")
    start = text.index(BENCH_START)
    end = text.index(BENCH_END, start)
    return f"{text[: start + len(BENCH_START)]}\n{replacement}\n{text[end:]}"


def render(
    docs: Path = DOCS,
    data: BenchmarkData | None = None,
    *,
    readme: Path | None = None,
) -> dict[Path, str]:
    if data is None:
        data = load()
    grouped = _group_records(data.records)
    reference = docs / "reference"
    files = {reference / "benchmarks.md": index(data, grouped)}
    for suite, spec in SUITE_BY_ID.items():
        files[reference / "benchmarks" / f"{suite}.md"] = suite_page(suite, spec, data, grouped)

    if readme is None and docs.resolve() == DOCS.resolve():
        readme = ROOT / "README.md"
    if readme is not None and readme.is_file():
        updated = _replace_marked(
            readme.read_text(encoding="utf-8"),
            _render_readme_block(data, grouped),
            str(readme),
        )
        if updated is not None:
            files[readme] = updated

    return files


def update(files: dict[Path, str], *, check: bool = False) -> list[Path]:
    changed: list[Path] = []
    for path, text in files.items():
        encoded = text.encode("utf-8")
        if not path.exists() or path.read_bytes() != encoded:
            changed.append(path)
            if not check:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(encoded)
    if changed and check:
        names = ", ".join(str(p) for p in changed)
        raise ValueError(f"stale files: {names}. Run python3 benchmarks/bench.py render")
    return changed

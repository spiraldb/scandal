"""Generate static ScanDAL benchmark pages and summary blocks from JSON.

Data file shape (`benchmarks/results.json`):

    {
      "schema_version": 1,
      "run": {
        "date": "2027-01-15",          // optional string or null
        "revision": "abcdef12",        // optional short/full git SHA or null
        "hardware": "Xeon, local NVMe",// optional public hardware note or null
        "workers": 8,                  // optional positive integer or null
        "notes": ["..."]               // optional list of methodology notes
      },
      "not_applicable": [              // optional list of unmeasured (suite, host, format) pairs
        {
          "suite": "tpcds-sf10",
          "host": "DuckDB",
          "format": "Lance",
          "reason": "Not measured in this run."
        }
      ],
      "records": [                     // one record per (suite, host, format, group, query)
        {
          "suite": "tpch-sf10",        // tpch-sf10 | tpch-object-store | clickbench | tpcds-sf10
                                       // | iceberg-local | iceberg-object-store
                                       // | delta-local | delta-object-store
          "host": "DataFusion",        // DataFusion | DuckDB | Polars
          "format": "Parquet",         // Parquet | Vortex | Lance | Iceberg | Delta
          "query": "Q6",               // query identifier
          "baseline_wall_ms": 142.3,   // positive finite median wall time (ms)
          "scandal_wall_ms": 98.1,     // positive finite median wall time (ms)
          "baseline_cpu_ms": 890.4,    // positive finite median CPU time (ms)
          "scandal_cpu_ms": 612.0,     // positive finite median CPU time (ms)
          "runs": 5,                   // positive integer run count
          "baseline": "DataFusion Parquet", // optional override of baseline label
          "group": "TPC-H SF10",            // optional sub-group label (table or engine mode)
          "note": "..."                     // optional short note shown per query or per table
        }
      ]
    }

Speedup is `baseline / scandal` (> 1 means ScanDAL is faster; < 1 means ScanDAL is slower).
Differences within +/-3% (0.97x to 1.03x) are classified as parity.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from html import escape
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


@dataclass(frozen=True)
class SuiteSpec:
    id: str
    page: str
    title: str
    short: str
    kind: str
    storage: str
    scale: str
    description: str
    pairs: tuple[tuple[str, str], ...]

    @property
    def hosts(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(h for h, _ in self.pairs))

    @property
    def formats(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(f for _, f in self.pairs))


@dataclass(frozen=True)
class PageSpec:
    filename: str
    title: str
    nav_label: str
    description: str
    intro: str
    suite_ids: tuple[str, ...]
    index_dataset: str
    index_baselines: str


SUITES: tuple[SuiteSpec, ...] = (
    SuiteSpec(
        id="tpch-sf10",
        page="benchmark-tpch.html",
        title="TPC-H SF10",
        short="TPC-H SF10 (local)",
        kind="sql",
        storage="Local storage",
        scale="SF10 · 22 queries · multiple files per table",
        description=(
            "22 TPC-H analytical queries at scale factor 10 on local storage, stored across "
            "multiple files per table so multi-file planning, lazy footer opening, and pushdown "
            "apply. Every query answer is verified against the engine's existing reader."
        ),
        pairs=(
            ("DataFusion", "Parquet"),
            ("DataFusion", "Vortex"),
            ("DataFusion", "Lance"),
            ("DuckDB", "Parquet"),
            ("DuckDB", "Vortex"),
            ("DuckDB", "Lance"),
            ("Polars", "Parquet"),
        ),
    ),
    SuiteSpec(
        id="tpch-object-store",
        page="benchmark-tpch.html",
        title="TPC-H SF10 · simulated object store",
        short="TPC-H SF10 (sim. object store)",
        kind="sql",
        storage="Simulated object store",
        scale="SF10 · 22 queries · Polars Parquet · simulated store",
        description=(
            "22 TPC-H analytical queries at scale factor 10 over a simulated object store "
            "(local latency and bandwidth simulation, not a real cloud store), comparing "
            "ScanDAL Parquet against Polars Parquet."
        ),
        pairs=(("Polars", "Parquet"),),
    ),
    SuiteSpec(
        id="clickbench",
        page="benchmark-clickbench.html",
        title="ClickBench",
        short="ClickBench",
        kind="sql",
        storage="Local storage",
        scale="100M rows · 43 queries · multiple files",
        description=(
            "All 43 ClickBench queries over the full 100 million row web-analytics dataset "
            "stored across multiple files. Polars is not measured on ClickBench. Every query "
            "answer is verified against the engine's existing reader."
        ),
        pairs=(
            ("DataFusion", "Parquet"),
            ("DataFusion", "Vortex"),
            ("DataFusion", "Lance"),
            ("DuckDB", "Parquet"),
            ("DuckDB", "Vortex"),
            ("DuckDB", "Lance"),
        ),
    ),
    SuiteSpec(
        id="tpcds-sf10",
        page="benchmark-tpcds.html",
        title="TPC-DS SF10",
        short="TPC-DS SF10",
        kind="sql",
        storage="Local storage",
        scale="SF10 · 99 queries · multiple files per table",
        description=(
            "99 TPC-DS decision-support queries at scale factor 10 across 24 tables stored in "
            "multiple files per table. Polars is not measured on TPC-DS. Every query answer is "
            "verified against the engine's existing reader. Known slow case: DuckDB picks worse "
            "join orders for Q72, Q17, Q25 and Q29 on Parquet with ScanDAL's estimates."
        ),
        pairs=(
            ("DataFusion", "Parquet"),
            ("DataFusion", "Vortex"),
            ("DataFusion", "Lance"),
            ("DuckDB", "Parquet"),
            ("DuckDB", "Vortex"),
            ("DuckDB", "Lance"),
        ),
    ),
    SuiteSpec(
        id="iceberg-local",
        page="benchmark-iceberg.html",
        title="Iceberg · local storage",
        short="Iceberg (local)",
        kind="table",
        storage="Local storage",
        scale="DataFusion · TPC-H SF10, month-partitioned TPC-H, ClickBench 100M",
        description=(
            "ScanDAL Iceberg against Apache Iceberg Rust on DataFusion over local storage "
            "across unpartitioned TPC-H SF10, month-partitioned TPC-H SF10, and 100 million-row "
            "ClickBench. Each table keeps its own average, counts, and chart scale."
        ),
        pairs=(("DataFusion", "Iceberg"),),
    ),
    SuiteSpec(
        id="iceberg-object-store",
        page="benchmark-iceberg.html",
        title="Iceberg · simulated object store",
        short="Iceberg (simulated object store)",
        kind="table",
        storage="Simulated object store",
        scale="DataFusion · TPC-H SF10, month-partitioned TPC-H, ClickBench 100M",
        description=(
            "ScanDAL Iceberg against Apache Iceberg Rust on DataFusion over a simulated object "
            "store (local latency and bandwidth simulation, not a real cloud store). Each table "
            "keeps its own average, counts, and chart scale."
        ),
        pairs=(("DataFusion", "Iceberg"),),
    ),
    SuiteSpec(
        id="delta-local",
        page="benchmark-delta.html",
        title="Delta · local storage",
        short="Delta (local)",
        kind="table",
        storage="Local storage",
        scale="DataFusion · Delta Lake tables",
        description=(
            "ScanDAL Delta against delta-rs on DataFusion over local storage. Each table keeps "
            "its own average, counts, and chart scale."
        ),
        pairs=(("DataFusion", "Delta"),),
    ),
    SuiteSpec(
        id="delta-object-store",
        page="benchmark-delta.html",
        title="Delta · simulated object store",
        short="Delta (simulated object store)",
        kind="table",
        storage="Simulated object store",
        scale="DataFusion · Delta Lake tables",
        description=(
            "ScanDAL Delta against delta-rs on DataFusion over a simulated object store (local "
            "latency and bandwidth simulation, not a real cloud store). Each table keeps its own "
            "average, counts, and chart scale."
        ),
        pairs=(("DataFusion", "Delta"),),
    ),
)

SUITE_BY_ID = {s.id: s for s in SUITES}
SQL_SUITES = tuple(s for s in SUITES if s.kind == "sql")
TABLE_SUITES = tuple(s for s in SUITES if s.kind == "table")

PAGES: tuple[PageSpec, ...] = (
    PageSpec(
        filename="benchmark-tpch.html",
        title="TPC-H SF10",
        nav_label="TPC-H SF10",
        description=(
            "Per-query wall and CPU times for ScanDAL vs native readers on TPC-H SF10 in "
            "DataFusion, DuckDB, and Polars."
        ),
        intro=(
            "22 TPC-H analytical queries at scale factor 10 across multiple files per table, "
            "comparing ScanDAL against DataFusion, DuckDB, and Polars on local storage and "
            "Polars on a simulated object store (not a real cloud store). Every query answer "
            "is verified equal."
        ),
        suite_ids=("tpch-sf10", "tpch-object-store"),
        index_dataset="22 queries · multiple files per table · local & simulated object store",
        index_baselines="DataFusion, DuckDB & Polars · Parquet, Vortex, Lance",
    ),
    PageSpec(
        filename="benchmark-clickbench.html",
        title="ClickBench",
        nav_label="ClickBench",
        description=(
            "Per-query wall and CPU times for ScanDAL vs native readers on 100M-row ClickBench "
            "in DataFusion and DuckDB."
        ),
        intro=SUITE_BY_ID["clickbench"].description,
        suite_ids=("clickbench",),
        index_dataset="43 queries · all 100M rows · multiple files · local",
        index_baselines="DataFusion & DuckDB · Parquet, Vortex, Lance",
    ),
    PageSpec(
        filename="benchmark-tpcds.html",
        title="TPC-DS SF10",
        nav_label="TPC-DS SF10",
        description=(
            "Per-query wall and CPU times for ScanDAL vs native readers on TPC-DS SF10 in "
            "DataFusion and DuckDB."
        ),
        intro=SUITE_BY_ID["tpcds-sf10"].description,
        suite_ids=("tpcds-sf10",),
        index_dataset="99 queries · multiple files per table · local",
        index_baselines="DataFusion & DuckDB · Parquet, Vortex, Lance",
    ),
    PageSpec(
        filename="benchmark-iceberg.html",
        title="Iceberg",
        nav_label="Iceberg",
        description=(
            "Per-query wall and CPU times for ScanDAL Iceberg vs Apache Iceberg Rust on "
            "DataFusion, locally and on a simulated object store."
        ),
        intro=(
            "Comparisons of ScanDAL Iceberg against Apache Iceberg Rust on DataFusion over "
            "local storage and a simulated object store (not a real cloud store). Each table "
            "is summarized and plotted separately. Every query answer is verified equal."
        ),
        suite_ids=("iceberg-local", "iceberg-object-store"),
        index_dataset="TPC-H SF10, month-partitioned TPC-H, ClickBench 100M · local & simulated object store",
        index_baselines="Apache Iceberg Rust on DataFusion",
    ),
    PageSpec(
        filename="benchmark-delta.html",
        title="Delta",
        nav_label="Delta",
        description=(
            "Per-query wall and CPU times for ScanDAL Delta vs delta-rs on DataFusion, "
            "locally and on a simulated object store."
        ),
        intro=(
            "Comparisons of ScanDAL Delta against delta-rs on DataFusion over local storage "
            "and a simulated object store (not a real cloud store). Each table is summarized "
            "and plotted separately. Every query answer is verified equal."
        ),
        suite_ids=("delta-local", "delta-object-store"),
        index_dataset="Delta Lake tables · local & simulated object store",
        index_baselines="delta-rs on DataFusion",
    ),
)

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


def pair_anchor(suite_id: str, host: str, fmt: str, group: str = "") -> str:
    parts = [slugify(suite_id), slugify(host), slugify(fmt)]
    if group:
        parts.append(slugify(group))
    return "-".join(p for p in parts if p)


def log_bound(speedups: list[float]) -> int:
    if not speedups:
        return 1
    peak = max(abs(math.log2(v)) for v in speedups)
    return max(1, math.ceil(peak))


def diverging_bar(speedup: float, bound: int, *, metric: str = "wall") -> str:
    kind = classify(speedup)
    ratio_log = math.log2(speedup)
    clamped = max(-float(bound), min(float(bound), ratio_log))
    offset = 50.0 * clamped / bound
    left = 50.0 + min(0.0, offset)
    width = max(1.5, abs(offset))
    if kind == "win":
        verdict = f"{speedup:.2f}× faster ({metric})"
    elif kind == "loss":
        verdict = f"{speedup:.2f}× slower ({metric})"
    else:
        verdict = f"{speedup:.2f}× within 3% parity ({metric})"
    return (
        f'<span class="bench-bar is-{kind}" role="img" aria-label="{escape(verdict)}">'
        f'<span class="bench-bar-fill" style="left:{left:.2f}%;width:{width:.2f}%"></span>'
        f"</span>"
    )


def summarize(records: list[Record]) -> dict[str, object]:
    wall_ratios = [r.wall_speedup for r in records]
    cpu_ratios = [r.cpu_speedup for r in records]
    wall_gm = geometric_mean(wall_ratios)
    cpu_gm = geometric_mean(cpu_ratios)
    wins = sum(1 for v in wall_ratios if classify(v) == "win")
    parity = sum(1 for v in wall_ratios if classify(v) == "parity")
    losses = sum(1 for v in wall_ratios if classify(v) == "loss")
    cpu_wins = sum(1 for v in cpu_ratios if classify(v) == "win")
    cpu_parity = sum(1 for v in cpu_ratios if classify(v) == "parity")
    cpu_losses = sum(1 for v in cpu_ratios if classify(v) == "loss")
    worst_wall = min(records, key=lambda r: r.wall_speedup)
    best_wall = max(records, key=lambda r: r.wall_speedup)
    worst_cpu = min(records, key=lambda r: r.cpu_speedup)
    best_cpu = max(records, key=lambda r: r.cpu_speedup)
    runs = sorted({r.runs for r in records})
    runs_label = str(runs[0]) if len(runs) == 1 else f"{runs[0]}–{runs[-1]}"
    return {
        "count": len(records),
        "wall_gm": wall_gm,
        "cpu_gm": cpu_gm,
        "base_wall_total": sum(r.baseline_wall_ms for r in records),
        "scandal_wall_total": sum(r.scandal_wall_ms for r in records),
        "base_cpu_total": sum(r.baseline_cpu_ms for r in records),
        "scandal_cpu_total": sum(r.scandal_cpu_ms for r in records),
        "wins": wins,
        "parity": parity,
        "losses": losses,
        "cpu_wins": cpu_wins,
        "cpu_parity": cpu_parity,
        "cpu_losses": cpu_losses,
        "worst_wall": worst_wall,
        "best_wall": best_wall,
        "worst_cpu": worst_cpu,
        "best_cpu": best_cpu,
        "runs_label": runs_label,
        "baseline": records[0].baseline,
    }


def _na_label(reason: str) -> str:
    return reason if reason.lower().startswith("not measured") else f"Not measured — {reason}"


def _run_banner(data: BenchmarkData) -> str:
    bits: list[str] = []
    if not data.records:
        bits.append('<span class="status-pill is-pending">Measurements pending</span>')
        bits.append("SF10 analytical suites and table-format comparisons.")
    else:
        total_pairs = sum(len(s.pairs) for s in SUITES) - len(data.not_applicable)
        measured_pairs = len({(r.suite, r.host, r.format) for r in data.records})
        state_cls = "is-live" if measured_pairs >= total_pairs else "is-partial"
        state_txt = (
            f"{measured_pairs}/{total_pairs} suite pairs measured"
            if measured_pairs < total_pairs
            else "All suite pairs measured"
        )
        bits.append(f'<span class="status-pill {state_cls}">{escape(state_txt)}</span>')
        if data.run.hardware:
            bits.append(escape(data.run.hardware))
        if data.run.workers:
            bits.append(f"{data.run.workers} workers")
        if data.run.date:
            bits.append(escape(data.run.date))
        if data.run.revision:
            bits.append(f"<code>{escape(data.run.revision[:10])}</code>")
    return (
        '<div class="run-info" id="overview">'
        f'<div>{" · ".join(bits)}</div>'
        '<a href="benchmarks.html#method">Method and verification</a>'
        "</div>"
    )


def _page_shell(title: str, description: str, content: str, *, index: bool = False) -> str:
    trail = "" if index else '<a class="back" href="benchmarks.html">← All benchmarks</a>'
    kind = "study-index" if index else "study-page"
    return f"""<!doctype html>
<!-- Generated by benchmarks/bench.py render from benchmarks/results.json -->
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<meta name="description" content="{escape(description)}">
<title>{escape(title)} · ScanDAL</title>
<link rel="icon" href="explainer/assets/favicon.svg">
<script src="explainer/appearance.js"></script>
<link rel="stylesheet" href="explainer/styles.css">
<link rel="stylesheet" href="site.css">
<link rel="stylesheet" href="studies.css">
</head>
<body data-site="benchmarks">
<a class="skip-link" href="#main">Skip to content</a>
<div id="sp-topbar"></div>
<noscript><nav aria-label="Main"><a href="index.html">Overview</a> · <a href="benchmarks.html">Benchmarks</a> · <a href="docs.html">Documentation</a> · <a href="explainer/index.html">The Book</a></nav></noscript>
<div class="layout {kind}">
<main id="main">
{trail}
<h1>{escape(title)}</h1>
{content}
</main>
<nav class="contents" aria-label="On this page"></nav>
</div>
<script src="explainer/shell.js"></script>
<script src="site.js"></script>
<script src="studies.js"></script>
</body>
</html>
"""


def _group_records(records: tuple[Record, ...]) -> GroupedRecords:
    grouped: GroupedRecords = {}
    for rec in records:
        buckets = grouped.setdefault((rec.suite, rec.host, rec.format), {})
        buckets.setdefault(rec.group, []).append(rec)
    return grouped


def _suite_href(suite: SuiteSpec) -> str:
    same_page = [s for s in SUITES if s.page == suite.page]
    return f"{suite.page}#{slugify(suite.id)}" if len(same_page) > 1 else suite.page


def _sql_pair_order() -> tuple[tuple[str, str], ...]:
    return tuple(dict.fromkeys(pair for s in SQL_SUITES for pair in s.pairs))


def _groups_for_pair(
    suites: tuple[SuiteSpec, ...],
    host: str,
    fmt: str,
    grouped: GroupedRecords,
) -> list[str]:
    found: list[str] = []
    for suite in suites:
        buckets = grouped.get((suite.id, host, fmt))
        if buckets:
            for g in buckets:
                if g not in found:
                    found.append(g)
    return found or [""]


def _render_overview_matrix(data: BenchmarkData, grouped: GroupedRecords) -> str:
    rows_html: list[str] = []
    for host, fmt in _sql_pair_order():
        groups = _groups_for_pair(SQL_SUITES, host, fmt, grouped)
        for group in groups:
            cells: list[str] = []
            for suite in SQL_SUITES:
                key = (suite.id, host, fmt)
                if (host, fmt) not in suite.pairs:
                    cells.append('<td class="is-na">not measured</td>')
                elif key in data.not_applicable:
                    reason = escape(data.not_applicable[key])
                    cells.append(f'<td class="is-na" title="{reason}">not measured</td>')
                elif key not in grouped:
                    anchor = f"{suite.page}#{pair_anchor(suite.id, host, fmt)}"
                    cells.append(f'<td class="is-pending"><a href="{anchor}">pending</a></td>')
                elif group not in grouped[key]:
                    cells.append('<td class="is-na">not measured</td>')
                else:
                    recs = grouped[key][group]
                    anchor = f"{suite.page}#{pair_anchor(suite.id, host, fmt, group)}"
                    s = summarize(recs)
                    w_gm = float(s["wall_gm"])
                    c_gm = float(s["cpu_gm"])
                    w_cls = classify(w_gm)
                    losses = int(s["losses"])
                    count = int(s["count"])
                    loss_note = f"{losses}/{count} slower"
                    cells.append(
                        f'<td class="matrix-cell is-{w_cls}" '
                        f'data-wall-gm="{w_gm:.4f}" data-cpu-gm="{c_gm:.4f}" '
                        f'data-wall-losses="{losses}" data-cpu-losses="{s["cpu_losses"]}" '
                        f'data-count="{count}">'
                        f'<a href="{anchor}">'
                        f'<strong class="metric-primary">{fmt_speedup(w_gm)}</strong>'
                        f'<small class="metric-secondary">CPU {fmt_speedup(c_gm)} · {escape(loss_note)}</small>'
                        f"</a></td>"
                    )
            group_sub = f"<small>{escape(group)}</small>" if group else ""
            rows_html.append(
                f'<tr data-host="{escape(host)}" data-format="{escape(fmt)}">'
                f'<th scope="row">{escape(host)} · {escape(fmt)}{group_sub}</th>'
                + "".join(cells)
                + "</tr>"
            )
    col_headers = "".join(
        f'<th scope="col"><a href="{_suite_href(s)}">{escape(s.short)}</a><small>{escape(s.scale)}</small></th>'
        for s in SQL_SUITES
    )
    return (
        '<div class="study-scroll" tabindex="0" role="region" aria-label="SQL benchmark matrix">'
        '<table class="overview-matrix">'
        "<caption>Geometric mean elapsed speedup over each engine's existing reader (higher is faster; ±3% is parity). "
        "Each cell links to its per-query breakdown.</caption>"
        "<thead><tr>"
        '<th scope="col">Engine &amp; format</th>'
        f"{col_headers}"
        "</tr></thead><tbody>"
        + "\n".join(rows_html)
        + "</tbody></table></div>"
    )


def _render_pair_summary_table(
    suites: tuple[SuiteSpec, ...],
    data: BenchmarkData,
    grouped: GroupedRecords,
    *,
    caption: str,
    show_suite_col: bool = True,
    measured_only: bool = False,
) -> str:
    active_speedups: list[float] = []
    for suite in suites:
        for host, fmt in suite.pairs:
            buckets = grouped.get((suite.id, host, fmt))
            if buckets:
                for recs in buckets.values():
                    s = summarize(recs)
                    active_speedups.extend([float(s["wall_gm"]), float(s["cpu_gm"])])
    bound = log_bound(active_speedups)
    limit = 2**bound

    rows: list[str] = []
    for suite in suites:
        suite_href = _suite_href(suite)
        suite_td = f'<td><a href="{suite_href}">{escape(suite.short)}</a></td>' if show_suite_col else ""
        for host, fmt in suite.pairs:
            key = (suite.id, host, fmt)
            base_name = DEFAULT_BASELINES.get((host, fmt), f"{host} {fmt}")
            if key in data.not_applicable:
                if measured_only:
                    continue
                label = escape(_na_label(data.not_applicable[key]))
                rows.append(
                    f'<tr class="is-na-row" data-host="{escape(host)}" data-format="{escape(fmt)}">'
                    f'<th scope="row">{escape(host)} · {escape(fmt)}</th>'
                    f"{suite_td}"
                    f'<td colspan="6" class="na-cell">{label}</td>'
                    f"</tr>"
                )
            elif key not in grouped:
                if measured_only:
                    continue
                anchor = f"{suite.page}#{pair_anchor(suite.id, host, fmt)}"
                rows.append(
                    f'<tr class="is-pending-row" data-host="{escape(host)}" data-format="{escape(fmt)}">'
                    f'<th scope="row"><a href="{anchor}">{escape(host)} · {escape(fmt)}</a>'
                    f'<small>vs {escape(base_name)}</small></th>'
                    f"{suite_td}"
                    f'<td class="num is-pending">pending</td>'
                    f'<td class="num is-pending">pending</td>'
                    f'<td class="is-pending">—</td>'
                    f'<td class="num is-pending">—</td>'
                    f'<td class="num is-pending">—</td>'
                    f'<td class="axis"><span class="bench-bar is-pending" aria-hidden="true"></span></td>'
                    f"</tr>"
                )
            else:
                for group, recs in grouped[key].items():
                    anchor = f"{suite.page}#{pair_anchor(suite.id, host, fmt, group)}"
                    s = summarize(recs)
                    w_gm = float(s["wall_gm"])
                    c_gm = float(s["cpu_gm"])
                    w_cls = classify(w_gm)
                    c_cls = classify(c_gm)
                    worst_w: Record = s["worst_wall"]  # type: ignore[assignment]
                    best_w: Record = s["best_wall"]  # type: ignore[assignment]
                    worst_c: Record = s["worst_cpu"]  # type: ignore[assignment]
                    best_c: Record = s["best_cpu"]  # type: ignore[assignment]
                    w_loss_cls = "is-loss" if int(s["losses"]) > 0 else "is-parity"
                    outcomes_html = (
                        f'<span class="outcome-counts">'
                        f'<span class="is-win">{s["wins"]}</span> / '
                        f'<span class="is-parity">{s["parity"]}</span> / '
                        f'<span class="{w_loss_cls}">{s["losses"]}</span>'
                        f"</span>"
                    )
                    worst_cls = classify(worst_w.wall_speedup)
                    title_label = f"{host} · {fmt} · {group}" if group else f"{host} · {fmt}"
                    rows.append(
                        f'<tr data-host="{escape(host)}" data-format="{escape(fmt)}" '
                        f'data-wall-speedup="{w_gm:.6f}" data-cpu-speedup="{c_gm:.6f}" '
                        f'data-bound="{bound}" '
                        f'data-worst-wall="{escape(worst_w.query)} · {fmt_speedup(worst_w.wall_speedup)}" '
                        f'data-best-wall="{escape(best_w.query)} · {fmt_speedup(best_w.wall_speedup)}" '
                        f'data-worst-cpu="{escape(worst_c.query)} · {fmt_speedup(worst_c.cpu_speedup)}" '
                        f'data-best-cpu="{escape(best_c.query)} · {fmt_speedup(best_c.cpu_speedup)}">'
                        f'<th scope="row"><a href="{anchor}">{escape(title_label)}</a>'
                        f'<small>vs {escape(str(s["baseline"]))} · {s["count"]}q · {s["runs_label"]} runs</small></th>'
                        f"{suite_td}"
                        f'<td class="num is-{w_cls}">{fmt_speedup(w_gm)}</td>'
                        f'<td class="num is-{c_cls}">{fmt_speedup(c_gm)}</td>'
                        f"<td>{outcomes_html}</td>"
                        f'<td class="num is-{worst_cls}">{escape(worst_w.query)} <small class="inline-ratio">{fmt_speedup(worst_w.wall_speedup)}</small></td>'
                        f'<td class="num is-{classify(best_w.wall_speedup)}">{escape(best_w.query)} <small class="inline-ratio">{fmt_speedup(best_w.wall_speedup)}</small></td>'
                        f'<td class="axis">{diverging_bar(w_gm, bound, metric="wall")}</td>'
                        f"</tr>"
                    )

    if not rows:
        return ""
    suite_th = '<th scope="col">Suite</th>' if show_suite_col else ""
    return (
        f'<div class="study-scroll" tabindex="0" role="region" aria-label="{escape(caption)}">'
        f'<table class="summary-table">'
        f"<caption>{escape(caption)}</caption>"
        f"<thead><tr>"
        f'<th scope="col">Integration</th>'
        f"{suite_th}"
        f'<th scope="col" class="num">Wall<small>geomean</small></th>'
        f'<th scope="col" class="num">CPU<small>geomean</small></th>'
        f'<th scope="col">Win / = / loss<small>wall</small></th>'
        f'<th scope="col" class="num">Slowest</th>'
        f'<th scope="col" class="num">Fastest</th>'
        f'<th scope="col" class="axis"><span><i>1/{limit}×</i><i>1×</i><i>{limit}×</i></span></th>'
        f"</tr></thead><tbody>"
        + "\n".join(rows)
        + "</tbody></table></div>"
    )


def _render_query_table(suite: SuiteSpec, host: str, fmt: str, group: str, records: list[Record]) -> str:
    anchor = pair_anchor(suite.id, host, fmt, group)
    s = summarize(records)
    bound = log_bound([r.wall_speedup for r in records] + [r.cpu_speedup for r in records])
    limit = 2**bound

    w_gm = float(s["wall_gm"])
    c_gm = float(s["cpu_gm"])
    worst_w: Record = s["worst_wall"]  # type: ignore[assignment]
    best_w: Record = s["best_wall"]  # type: ignore[assignment]

    unique_notes = {r.note for r in records}
    shared_note = next(iter(unique_notes)) if len(records) > 1 and len(unique_notes) == 1 else ""

    stats_strip = (
        '<div class="pair-stats">'
        f'<div><span>Wall geomean</span><strong class="is-{classify(w_gm)}">{fmt_speedup(w_gm)}</strong>'
        f'<small>{fmt_ms(float(s["base_wall_total"]))} → {fmt_ms(float(s["scandal_wall_total"]))} ms total</small></div>'
        f'<div><span>CPU geomean</span><strong class="is-{classify(c_gm)}">{fmt_speedup(c_gm)}</strong>'
        f'<small>{fmt_ms(float(s["base_cpu_total"]))} → {fmt_ms(float(s["scandal_cpu_total"]))} ms total</small></div>'
        f'<div><span>Query outcomes (wall)</span><strong>'
        f'<span class="is-win">{s["wins"]} faster</span> · '
        f'<span class="is-parity">{s["parity"]} parity</span> · '
        f'<span class="{"is-loss" if int(s["losses"]) else "is-parity"}">{s["losses"]} slower</span>'
        f"</strong><small>{s['count']} queries · {s['runs_label']} runs each</small></div>"
        f'<div><span>Range (wall)</span><strong>'
        f'<span class="is-{classify(worst_w.wall_speedup)}">{escape(worst_w.query)} {fmt_speedup(worst_w.wall_speedup)}</span>'
        f' to <span class="is-{classify(best_w.wall_speedup)}">{escape(best_w.query)} {fmt_speedup(best_w.wall_speedup)}</span>'
        f"</strong><small>Slowest to fastest</small></div>"
        "</div>"
    )

    toolbar = (
        '<div class="table-tools" hidden>'
        '<label>Sort '
        '<select class="sort-select" aria-label="Sort queries">'
        '<option value="order">Query order</option>'
        '<option value="slower">Slowest first (losses)</option>'
        '<option value="faster">Fastest first (wins)</option>'
        '<option value="baseline">Longest baseline</option>'
        "</select></label>"
        '<div class="outcome-filter" role="group" aria-label="Filter by outcome">'
        '<button type="button" data-outcome="all" aria-pressed="true">All</button>'
        '<button type="button" data-outcome="loss" aria-pressed="false">Slower</button>'
        '<button type="button" data-outcome="parity" aria-pressed="false">Within 3%</button>'
        '<button type="button" data-outcome="win" aria-pressed="false">Faster</button>'
        "</div>"
        "</div>"
    )

    rows: list[str] = []
    for idx, rec in enumerate(records):
        w_cls = classify(rec.wall_speedup)
        c_cls = classify(rec.cpu_speedup)
        sub = f"<small>{escape(rec.note)}</small>" if rec.note and not shared_note else ""
        rows.append(
            f'<tr class="q-row is-{w_cls}" '
            f'data-index="{idx}" '
            f'data-wall-speedup="{rec.wall_speedup:.6f}" '
            f'data-cpu-speedup="{rec.cpu_speedup:.6f}" '
            f'data-wall-outcome="{w_cls}" '
            f'data-cpu-outcome="{c_cls}" '
            f'data-base-wall="{rec.baseline_wall_ms:.6f}" '
            f'data-base-cpu="{rec.baseline_cpu_ms:.6f}" '
            f'data-bound="{bound}">'
            f'<th scope="row">{escape(rec.query)}{sub}</th>'
            f'<td class="num">{fmt_ms(rec.baseline_wall_ms)}</td>'
            f'<td class="num">{fmt_ms(rec.scandal_wall_ms)}</td>'
            f'<td class="num is-{w_cls} metric-wall">{fmt_speedup(rec.wall_speedup)}</td>'
            f'<td class="axis">{diverging_bar(rec.wall_speedup, bound, metric="wall")}</td>'
            f'<td class="num">{fmt_ms(rec.baseline_cpu_ms)}</td>'
            f'<td class="num">{fmt_ms(rec.scandal_cpu_ms)}</td>'
            f'<td class="num is-{c_cls} metric-cpu">{fmt_speedup(rec.cpu_speedup)}</td>'
            f'<td class="num">{rec.runs}</td>'
            f"</tr>"
        )

    heading = f"{host} · {fmt} · {group}" if group else f"{host} · {fmt}"
    note_html = f'<p class="conditions">{escape(shared_note)}</p>' if shared_note else ""
    aria = f"{suite.title} {heading} per-query results"
    return (
        f'<section class="pair-section" id="{anchor}" data-host="{escape(host)}" data-format="{escape(fmt)}">'
        f'<header class="pair-head"><h3>{escape(heading)}</h3>'
        f'<span class="pair-baseline">Baseline: {escape(str(s["baseline"]))}</span></header>'
        f"{note_html}"
        f"{stats_strip}"
        f"{toolbar}"
        f'<div class="study-scroll" tabindex="0" role="region" aria-label="{escape(aria)}">'
        f'<table class="query-table" data-bound="{bound}">'
        f"<caption>Median wall and CPU times in milliseconds · Speedup = baseline ÷ ScanDAL (&gt; 1× faster, &lt; 1× slower) · "
        f"Log scale 1/{limit}× to {limit}×</caption>"
        f"<thead><tr>"
        f'<th scope="col">Query</th>'
        f'<th scope="col" class="num">Base wall<small>ms</small></th>'
        f'<th scope="col" class="num">ScanDAL wall<small>ms</small></th>'
        f'<th scope="col" class="num">Wall<small>speedup</small></th>'
        f'<th scope="col" class="axis"><span><i>1/{limit}×</i><i>1×</i><i>{limit}×</i></span></th>'
        f'<th scope="col" class="num">Base CPU<small>ms</small></th>'
        f'<th scope="col" class="num">ScanDAL CPU<small>ms</small></th>'
        f'<th scope="col" class="num">CPU<small>speedup</small></th>'
        f'<th scope="col" class="num">Runs</th>'
        f"</tr></thead><tbody>"
        + "\n".join(rows)
        + "</tbody></table></div></section>"
    )


def _render_pending_pair(suite: SuiteSpec, host: str, fmt: str, reason: str | None) -> str:
    anchor = pair_anchor(suite.id, host, fmt)
    base_name = DEFAULT_BASELINES.get((host, fmt), f"{host} {fmt}")
    if reason is not None:
        body = f'<p class="pending-note">{escape(_na_label(reason))}</p>'
    else:
        body = (
            '<p class="pending-note">'
            f"Pending measurement against <strong>{escape(base_name)}</strong>. "
            "Once recorded, every query appears here with baseline and ScanDAL wall time, "
            "CPU time, speedup ratio, diverging bar, and run count."
            "</p>"
        )
    return (
        f'<section class="pair-section is-pending-section" id="{anchor}" '
        f'data-host="{escape(host)}" data-format="{escape(fmt)}">'
        f'<header class="pair-head"><h3>{escape(host)} · {escape(fmt)}</h3>'
        f'<span class="status-pill {"is-na" if reason else "is-pending"}">'
        f'{"Not measured" if reason else "Pending"}</span></header>'
        f"{body}</section>"
    )


def _suite_controls(hosts: tuple[str, ...], formats: tuple[str, ...], *, has_records: bool) -> str:
    host_btns = "".join(
        f'<button type="button" data-filter-host="{escape(h)}" aria-pressed="false">{escape(h)}</button>'
        for h in hosts
    )
    fmt_btns = "".join(
        f'<button type="button" data-filter-format="{escape(f)}" aria-pressed="false">{escape(f)}</button>'
        for f in formats
    )
    parts: list[str] = []
    if len(hosts) > 1:
        parts.append(
            '<div class="filter-group" role="group" aria-label="Filter by host">'
            '<button type="button" data-filter-host="" aria-pressed="true">All hosts</button>'
            f"{host_btns}</div>"
        )
    if len(formats) > 1:
        parts.append(
            '<div class="filter-group" role="group" aria-label="Filter by format">'
            '<button type="button" data-filter-format="" aria-pressed="true">All formats</button>'
            f"{fmt_btns}</div>"
        )
    if has_records:
        parts.append(
            '<div class="filter-group" role="group" aria-label="Primary bar metric">'
            '<button type="button" data-metric="wall" aria-pressed="true">Bars: Wall time</button>'
            '<button type="button" data-metric="cpu" aria-pressed="false">Bars: CPU time</button>'
            "</div>"
        )
    if not parts:
        return ""
    return f'<div class="bench-controls" hidden>{"".join(parts)}</div>'


def _render_suite_page(page: PageSpec, data: BenchmarkData, grouped: GroupedRecords) -> str:
    suites = tuple(SUITE_BY_ID[sid] for sid in page.suite_ids)
    all_hosts = tuple(dict.fromkeys(h for s in suites for h in s.hosts))
    all_formats = tuple(dict.fromkeys(f for s in suites for f in s.formats))
    suite_ids = set(page.suite_ids)
    suite_records = [r for r in data.records if r.suite in suite_ids]

    body_parts: list[str] = [_run_banner(data)]
    if len(suites) == 1:
        s = suites[0]
        body_parts.append(f'<p class="conditions">{escape(s.scale)} · {escape(s.storage)}</p>')
    body_parts.append(f"<p>{escape(page.intro)}</p>")

    body_parts.append(_suite_controls(all_hosts, all_formats, has_records=bool(suite_records)))
    body_parts.append(
        '<div class="bench-legend">'
        '<span><i class="swatch is-loss"></i>Slower (&lt; 0.97×)</span>'
        '<span><i class="swatch is-parity"></i>Within 3% (0.97×–1.03×)</span>'
        '<span><i class="swatch is-win"></i>Faster (&gt; 1.03×)</span>'
        '<span class="legend-note">Speedup = baseline ÷ ScanDAL · higher is faster</span>'
        "</div>"
    )

    body_parts.append('<h2 id="summary">Summary</h2>')
    body_parts.append(
        _render_pair_summary_table(
            suites,
            data,
            grouped,
            caption=f"{page.title} · geometric mean speedup per integration and table",
            show_suite_col=len(suites) > 1,
        )
    )

    for suite in suites:
        heading = f"Per-query results · {suite.storage}" if len(suites) > 1 else "Per-query results"
        body_parts.append(f'<h2 id="{slugify(suite.id)}">{escape(heading)}</h2>')
        if len(suites) > 1:
            body_parts.append(f'<p class="conditions">{escape(suite.scale)}</p>')
            body_parts.append(f"<p>{escape(suite.description)}</p>")
        for host, fmt in suite.pairs:
            key = (suite.id, host, fmt)
            buckets = grouped.get(key)
            if buckets:
                for group, recs in buckets.items():
                    body_parts.append(_render_query_table(suite, host, fmt, group, recs))
            else:
                body_parts.append(_render_pending_pair(suite, host, fmt, data.not_applicable.get(key)))

    other_links = [("All benchmarks", "benchmarks.html"), *((p.nav_label, p.filename) for p in PAGES)]
    body_parts.append(
        '<div class="links">'
        + "".join(f'<a href="{href}">{escape(label)}</a>' for label, href in other_links)
        + "</div>"
    )
    return _page_shell(page.title, page.description, "\n".join(body_parts))


def _render_index(data: BenchmarkData, grouped: GroupedRecords) -> str:
    all_hosts = tuple(dict.fromkeys(h for s in SUITES for h in s.hosts))
    all_formats = tuple(dict.fromkeys(f for s in SUITES for f in s.formats))

    notes_html = ""
    if data.run.notes:
        items = "".join(f"<li>{escape(n)}</li>" for n in data.run.notes)
        notes_html = f'<ul class="method-notes">{items}</ul>'

    parts = [
        _run_banner(data),
        (
            "<p>Paired comparisons of ScanDAL against each query engine’s existing reader "
            "on scale-factor 10 analytical suites, 100 million-row ClickBench, and Iceberg and "
            "Delta tables. Object-store runs use a local simulated store, not a real cloud store. "
            "Every query answer is checked for equality, and both elapsed wall time and process "
            "CPU time are reported per query.</p>"
        ),
        _suite_controls(all_hosts, all_formats, has_records=bool(data.records)),
        (
            '<div class="bench-legend">'
            '<span><i class="swatch is-loss"></i>Slower (&lt; 0.97×)</span>'
            '<span><i class="swatch is-parity"></i>Within 3% (0.97×–1.03×)</span>'
            '<span><i class="swatch is-win"></i>Faster (&gt; 1.03×)</span>'
            '<span class="legend-note">Speedup = baseline ÷ ScanDAL · higher is faster</span>'
            "</div>"
        ),
        '<h2 id="sql-suites">Analytical SQL suites</h2>',
        (
            "<p>TPC-H SF10, ClickBench (all 100 million rows), and TPC-DS SF10 stored across "
            "multiple files per table, comparing ScanDAL against DataFusion, DuckDB, and Polars "
            "readers where measured. Polars is not measured on ClickBench and TPC-DS.</p>"
        ),
        _render_overview_matrix(data, grouped),
        _render_pair_summary_table(
            SQL_SUITES,
            data,
            grouped,
            caption="Measured SQL pairs · geometric means, win/parity/loss split, and slowest/fastest queries",
            show_suite_col=True,
            measured_only=True,
        ),
        (
            '<div class="links">'
            '<a href="benchmark-tpch.html">TPC-H SF10 per-query →</a>'
            '<a href="benchmark-clickbench.html">ClickBench per-query →</a>'
            '<a href="benchmark-tpcds.html">TPC-DS SF10 per-query →</a>'
            "</div>"
        ),
        '<h2 id="table-formats">Table formats on DataFusion</h2>',
        (
            "<p>ScanDAL Iceberg (against Apache Iceberg Rust) and ScanDAL Delta (against delta-rs) "
            "on DataFusion over local storage and a simulated object store. Each table keeps its "
            "own row, geometric mean, and chart scale.</p>"
        ),
        _render_pair_summary_table(
            TABLE_SUITES,
            data,
            grouped,
            caption="Table formats on DataFusion · one row per table, local storage and simulated object store",
            show_suite_col=True,
        ),
        (
            '<div class="links">'
            '<a href="benchmark-iceberg.html">Iceberg per-query →</a>'
            '<a href="benchmark-delta.html">Delta per-query →</a>'
            "</div>"
        ),
        '<h2 id="method">Method and verification</h2>',
        (
            f"{notes_html}"
            '<dl class="topics">'
            "<dt>Speedup and parity</dt>"
            "<dd>Speedup is <code>baseline ÷ ScanDAL</code> (higher is faster). Differences "
            "within ±3% (0.97×–1.03×) are treated as parity. Every suite page highlights slower "
            "queries alongside faster ones, lists the slowest query in the summary, and supports "
            "one-click sorting by slowest first and filtering to slower queries.</dd>"
            "<dt>Wall time and CPU time</dt>"
            "<dd>Each query records both median elapsed wall time and median process CPU time "
            "alongside the run count, separating work reduction from parallelism.</dd>"
            "<dt>Per-table averages</dt>"
            "<dd>Where a suite covers multiple tables or engine modes, every geometric mean, "
            "win/parity/loss count, and chart scale is computed per group. Tables are never "
            "averaged together.</dd>"
            "</dl>"
        ),
    ]
    return _page_shell(
        "Benchmarks",
        "Paired wall-time and CPU-time comparisons of ScanDAL against native Parquet, Vortex, Lance, Iceberg, and Delta readers on DataFusion, DuckDB, and Polars.",
        "\n".join(parts),
        index=True,
    )


def _cell_speedup_text(
    suite_id: str,
    host: str,
    fmt: str,
    group: str,
    data: BenchmarkData,
    grouped: GroupedRecords,
) -> str:
    spec = SUITE_BY_ID[suite_id]
    key = (suite_id, host, fmt)
    if (host, fmt) not in spec.pairs or key in data.not_applicable:
        return "not measured"
    if key not in grouped:
        return "pending"
    recs = grouped[key].get(group)
    if not recs:
        return "not measured"
    return fmt_speedup(float(summarize(recs)["wall_gm"]))


def _render_readme_table_format(
    fmt: str,
    baseline: str,
    local_id: str,
    remote_id: str,
    data: BenchmarkData,
    grouped: GroupedRecords,
) -> list[str]:
    host = "DataFusion"
    groups = _groups_for_pair((SUITE_BY_ID[local_id], SUITE_BY_ID[remote_id]), host, fmt, grouped)
    lines = [
        f"#### {fmt} ({host} vs {baseline})",
        "",
        "| Table | Local | Simulated object store |",
        "| --- | ---: | ---: |",
    ]
    for group in groups:
        label = group or f"{host} {fmt}"
        local_val = _cell_speedup_text(local_id, host, fmt, group, data, grouped)
        remote_val = _cell_speedup_text(remote_id, host, fmt, group, data, grouped)
        lines.append(f"| {label} | {local_val} | {remote_val} |")
    return lines


def _render_readme_block(data: BenchmarkData, grouped: GroupedRecords) -> str:
    lines: list[str] = [
        "| Engine & Format | TPC-H SF10 | ClickBench | TPC-DS SF10 |",
        "| --- | ---: | ---: | ---: |",
    ]
    for host in ("DataFusion", "DuckDB"):
        for fmt in ("Parquet", "Vortex", "Lance"):
            tpch = _cell_speedup_text("tpch-sf10", host, fmt, "", data, grouped)
            cb = _cell_speedup_text("clickbench", host, fmt, "", data, grouped)
            tpcds = _cell_speedup_text("tpcds-sf10", host, fmt, "", data, grouped)
            lines.append(f"| {host} {fmt} | {tpch} | {cb} | {tpcds} |")

    lines.append("")
    lines.extend(
        [
            "#### Polars (Parquet)",
            "",
            "| Engine | TPC-H SF10 (local) | TPC-H SF10 (simulated object store) | ClickBench | TPC-DS SF10 |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
    )
    polars_suites = (SUITE_BY_ID["tpch-sf10"], SUITE_BY_ID["tpch-object-store"])
    for group in _groups_for_pair(polars_suites, "Polars", "Parquet", grouped):
        label = f"Polars Parquet ({group})" if group else "Polars Parquet"
        local_val = _cell_speedup_text("tpch-sf10", "Polars", "Parquet", group, data, grouped)
        remote_val = _cell_speedup_text("tpch-object-store", "Polars", "Parquet", group, data, grouped)
        lines.append(f"| {label} | {local_val} | {remote_val} | not measured | not measured |")

    for fmt, baseline, local_id, remote_id in (
        ("Iceberg", "Apache Iceberg Rust", "iceberg-local", "iceberg-object-store"),
        ("Delta", "delta-rs", "delta-local", "delta-object-store"),
    ):
        lines.append("")
        lines.extend(_render_readme_table_format(fmt, baseline, local_id, remote_id, data, grouped))

    return "\n".join(lines)


def _page_status_cell(page: PageSpec, data: BenchmarkData, grouped: GroupedRecords) -> tuple[str, str]:
    gms: list[float] = []
    pending = 0
    for suite_id in page.suite_ids:
        suite = SUITE_BY_ID[suite_id]
        for host, fmt in suite.pairs:
            key = (suite_id, host, fmt)
            if key in data.not_applicable:
                continue
            buckets = grouped.get(key)
            if not buckets:
                pending += 1
            else:
                for recs in buckets.values():
                    gms.append(float(summarize(recs)["wall_gm"]))
    if not gms:
        return ("num is-pending", "pending") if pending else ("num is-na", "not measured")
    lo, hi = min(gms), max(gms)
    span = fmt_speedup(lo) if len(gms) == 1 else f"{fmt_speedup(lo)}–{fmt_speedup(hi)}"
    text = f"{span} ({pending} pending)" if pending else span
    if lo > 1.0 + PARITY_BAND:
        cls = "num is-win"
    elif hi < 1.0 - PARITY_BAND:
        cls = "num is-loss"
    else:
        cls = "num"
    return cls, text


def _render_site_index_rows(data: BenchmarkData, grouped: GroupedRecords) -> str:
    rows: list[str] = []
    for page in PAGES:
        cls, text = _page_status_cell(page, data, grouped)
        rows.append(
            "      <tr>\n"
            f'        <th scope="row"><a href="{page.filename}">{escape(page.nav_label)}</a></th>\n'
            f"        <td>{escape(page.index_dataset)}</td>\n"
            f"        <td>{escape(page.index_baselines)}</td>\n"
            f'        <td class="{cls}">{escape(text)}</td>\n'
            "      </tr>"
        )
    return "\n".join(rows)


def _render_explainer_rows(data: BenchmarkData, grouped: GroupedRecords) -> str:
    rows: list[str] = []
    for host in ("DataFusion", "DuckDB"):
        for fmt in ("Parquet", "Vortex", "Lance"):
            tpch = _cell_speedup_text("tpch-sf10", host, fmt, "", data, grouped)
            cb = _cell_speedup_text("clickbench", host, fmt, "", data, grouped)
            tpcds = _cell_speedup_text("tpcds-sf10", host, fmt, "", data, grouped)
            rows.append(
                f'          <tr><td data-th="Engine &amp; format">{escape(host)} · {escape(fmt)}</td>'
                f'<td data-th="TPC-H SF10">{escape(tpch)}</td>'
                f'<td data-th="ClickBench (100M)">{escape(cb)}</td>'
                f'<td data-th="TPC-DS SF10">{escape(tpcds)}</td></tr>'
            )
    return "\n".join(rows)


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
    files: dict[Path, str] = {
        docs / "benchmarks.html": _render_index(data, grouped),
    }
    for page in PAGES:
        files[docs / page.filename] = _render_suite_page(page, data, grouped)

    site_index = docs / "index.html"
    if site_index.is_file():
        updated = _replace_marked(
            site_index.read_text(encoding="utf-8"),
            _render_site_index_rows(data, grouped),
            str(site_index),
        )
        if updated is not None:
            files[site_index] = updated

    explainer_evidence = docs / "explainer" / "evidence.html"
    if explainer_evidence.is_file():
        updated = _replace_marked(
            explainer_evidence.read_text(encoding="utf-8"),
            _render_explainer_rows(data, grouped),
            str(explainer_evidence),
        )
        if updated is not None:
            files[explainer_evidence] = updated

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


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Render static benchmark pages from JSON.")
    parser.add_argument("--data", type=Path, default=DEFAULT_DATA, help="Path to results JSON.")
    parser.add_argument("--out", type=Path, default=DOCS, help="Output docs directory.")
    parser.add_argument("--readme", type=Path, default=None, help="Optional README path for generated block.")
    parser.add_argument("--check", action="store_true", help="Fail if generated pages are stale.")
    opts = parser.parse_args()
    rendered = render(opts.out, load(opts.data), readme=opts.readme)
    touched = update(rendered, check=opts.check)
    for item in touched:
        print("Updated", item)

"""Tests for benchmark results validation, HTML/README rendering, links, and stale-output checks."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit

import pages


class _Document(HTMLParser):
    def __init__(self, text: str) -> None:
        super().__init__()
        self.links: list[str] = []
        self.ids: set[str] = set()
        self.tables_outside_scroll: int = 0
        self._scroll_depth: int = 0
        self._stack: list[tuple[str, bool]] = []
        self.feed(text)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        ident = attr_map.get("id")
        if ident:
            if ident in self.ids:
                raise ValueError(f"duplicate id {ident!r}")
            self.ids.add(ident)
        if tag == "a" and attr_map.get("href"):
            self.links.append(attr_map["href"])
        classes = set((attr_map.get("class") or "").split())
        is_scroll = bool(classes & {"study-scroll", "scroll", "tbl-scroll"})
        if tag == "table" and self._scroll_depth == 0:
            self.tables_outside_scroll += 1
        if tag not in {"meta", "link", "br", "hr", "img", "input"}:
            self._stack.append((tag, is_scroll))
            if is_scroll:
                self._scroll_depth += 1

    def handle_endtag(self, tag: str) -> None:
        while self._stack:
            open_tag, was_scroll = self._stack.pop()
            if was_scroll:
                self._scroll_depth -= 1
            if open_tag == tag:
                break


def _sample_payload(*, include_delta: bool = False, include_polars: bool = False) -> dict:
    records = [
        {
            "suite": "tpch-sf10",
            "host": "DataFusion",
            "format": "Parquet",
            "query": "Q6",
            "baseline_wall_ms": 140.0,
            "scandal_wall_ms": 70.0,
            "baseline_cpu_ms": 900.0,
            "scandal_cpu_ms": 450.0,
            "runs": 5,
        },
        {
            "suite": "tpch-sf10",
            "host": "DataFusion",
            "format": "Parquet",
            "query": "Q18",
            "baseline_wall_ms": 200.0,
            "scandal_wall_ms": 250.0,
            "baseline_cpu_ms": 1400.0,
            "scandal_cpu_ms": 1600.0,
            "runs": 5,
            "note": "Join-heavy query with extra decode overhead",
        },
        {
            "suite": "tpch-sf10",
            "host": "DataFusion",
            "format": "Parquet",
            "query": "Q1",
            "baseline_wall_ms": 300.0,
            "scandal_wall_ms": 297.0,
            "baseline_cpu_ms": 2100.0,
            "scandal_cpu_ms": 2080.0,
            "runs": 5,
        },
        {
            "suite": "iceberg-object-store",
            "host": "DataFusion",
            "format": "Iceberg",
            "query": "Q1",
            "group": "TPC-H SF10",
            "baseline_wall_ms": 400.0,
            "scandal_wall_ms": 200.0,
            "baseline_cpu_ms": 400.0,
            "scandal_cpu_ms": 200.0,
            "runs": 3,
            "note": "Simulated S3, 30 ms latency and 100 MiB/s per request",
        },
        {
            "suite": "iceberg-object-store",
            "host": "DataFusion",
            "format": "Iceberg",
            "query": "Q1",
            "group": "TPC-H SF10, partitioned by month",
            "baseline_wall_ms": 1600.0,
            "scandal_wall_ms": 100.0,
            "baseline_cpu_ms": 800.0,
            "scandal_cpu_ms": 200.0,
            "runs": 3,
            "note": "Simulated S3, 30 ms latency and 100 MiB/s per request",
        },
    ]
    if include_delta:
        records.extend(
            [
                {
                    "suite": "delta-local",
                    "host": "DataFusion",
                    "format": "Delta",
                    "query": "Q1",
                    "group": "TPC-H SF10",
                    "baseline_wall_ms": 500.0,
                    "scandal_wall_ms": 250.0,
                    "baseline_cpu_ms": 1200.0,
                    "scandal_cpu_ms": 600.0,
                    "runs": 3,
                },
                {
                    "suite": "delta-local",
                    "host": "DataFusion",
                    "format": "Delta",
                    "query": "Q1",
                    "group": "ClickBench, 100M rows",
                    "baseline_wall_ms": 900.0,
                    "scandal_wall_ms": 300.0,
                    "baseline_cpu_ms": 1800.0,
                    "scandal_cpu_ms": 900.0,
                    "runs": 3,
                },
                {
                    "suite": "delta-object-store",
                    "host": "DataFusion",
                    "format": "Delta",
                    "query": "Q1",
                    "group": "TPC-H SF10",
                    "baseline_wall_ms": 800.0,
                    "scandal_wall_ms": 200.0,
                    "baseline_cpu_ms": 1200.0,
                    "scandal_cpu_ms": 600.0,
                    "runs": 3,
                },
            ]
        )
    if include_polars:
        records.extend(
            [
                {
                    "suite": "tpch-sf10",
                    "host": "Polars",
                    "format": "Parquet",
                    "query": "Q6",
                    "group": "Streaming",
                    "baseline_wall_ms": 80.0,
                    "scandal_wall_ms": 100.0,
                    "baseline_cpu_ms": 400.0,
                    "scandal_cpu_ms": 420.0,
                    "runs": 3,
                },
                {
                    "suite": "tpch-sf10",
                    "host": "Polars",
                    "format": "Parquet",
                    "query": "Q6",
                    "group": "In-memory",
                    "baseline_wall_ms": 150.0,
                    "scandal_wall_ms": 100.0,
                    "baseline_cpu_ms": 600.0,
                    "scandal_cpu_ms": 420.0,
                    "runs": 3,
                },
                {
                    "suite": "tpch-object-store",
                    "host": "Polars",
                    "format": "Parquet",
                    "query": "Q6",
                    "group": "Streaming",
                    "baseline_wall_ms": 600.0,
                    "scandal_wall_ms": 300.0,
                    "baseline_cpu_ms": 400.0,
                    "scandal_cpu_ms": 380.0,
                    "runs": 3,
                },
            ]
        )
    return {
        "schema_version": 1,
        "run": {
            "date": "2027-01-15",
            "revision": "abcdef123456",
            "hardware": "Test Xeon, local NVMe",
            "workers": 8,
            "notes": ["Synthetic test data only.", "Simulated S3 note from run.notes."],
        },
        "not_applicable": [
            {
                "suite": "tpcds-sf10",
                "host": "DuckDB",
                "format": "Lance",
                "reason": "Not measured in this run.",
            }
        ],
        "records": records,
    }


def _seed_marked_files(out: Path) -> Path:
    (out / "index.html").write_text(
        f'<!doctype html><html><body><div class="scroll"><table><tbody>\n{pages.BENCH_START}\nold\n{pages.BENCH_END}\n</tbody></table></div></body></html>\n',
        encoding="utf-8",
    )
    readme = out / "README.md"
    readme.write_text(
        f"### Benchmarks\n\n{pages.BENCH_START}\nold\n{pages.BENCH_END}\n",
        encoding="utf-8",
    )
    return readme


class SchemaValidation(unittest.TestCase):
    def test_shipped_results_json_is_valid(self) -> None:
        data = pages.load(pages.DEFAULT_DATA)
        self.assertGreater(len(data.records), 0)
        iceberg_groups = {r.group for r in data.records if r.suite == "iceberg-local"}
        self.assertEqual(
            iceberg_groups,
            {"TPC-H SF10", "TPC-H SF10, partitioned by month", "ClickBench, 100M rows"},
        )

    def test_valid_payload_loads_grouped_delta_and_polars(self) -> None:
        data = pages.validate(_sample_payload(include_delta=True, include_polars=True))
        self.assertEqual(len(data.records), 11)
        q6, q18, q1 = data.records[:3]
        self.assertAlmostEqual(q6.wall_speedup, 2.0)
        self.assertEqual(pages.classify(q6.wall_speedup), "win")
        self.assertAlmostEqual(q18.wall_speedup, 0.8)
        self.assertEqual(pages.classify(q18.wall_speedup), "loss")
        self.assertEqual(pages.classify(q1.wall_speedup), "parity")
        delta_rec = next(r for r in data.records if r.format == "Delta")
        polars_rec = next(r for r in data.records if r.host == "Polars")
        self.assertEqual(delta_rec.baseline, "delta-rs")
        self.assertEqual(polars_rec.baseline, "Polars Parquet")

    def test_rejects_bad_records(self) -> None:
        base = _sample_payload()
        cases = [
            ("wrong schema", {**base, "schema_version": 2}, "schema_version"),
            (
                "duplicate query in same group",
                {**base, "records": [base["records"][3], base["records"][3]]},
                "duplicate record",
            ),
            (
                "colliding group anchor slug",
                {
                    **base,
                    "records": [
                        base["records"][3],
                        {**base["records"][3], "group": "TPC-H  SF10"},
                    ],
                },
                "anchor slug collides",
            ),
            (
                "non-positive wall",
                {**base, "records": [{**base["records"][0], "scandal_wall_ms": 0}]},
                "finite and > 0",
            ),
            (
                "boolean runs",
                {**base, "records": [{**base["records"][0], "runs": True}]},
                "positive integer",
            ),
            (
                "unknown suite",
                {**base, "records": [{**base["records"][0], "suite": "tpch-sf1"}]},
                "unknown",
            ),
            (
                "invalid host for iceberg",
                {**base, "records": [{**base["records"][3], "host": "DuckDB"}]},
                "not valid",
            ),
            (
                "invalid format for polars on tpch",
                {**base, "records": [{**base["records"][0], "host": "Polars", "format": "Vortex"}]},
                "not valid",
            ),
            (
                "polars not valid on clickbench",
                {**base, "records": [{**base["records"][0], "suite": "clickbench", "host": "Polars"}]},
                "not valid",
            ),
            (
                "datafusion not valid on tpch-object-store",
                {**base, "records": [{**base["records"][0], "suite": "tpch-object-store"}]},
                "not valid",
            ),
            (
                "invalid host for delta",
                {
                    **base,
                    "records": [
                        {
                            **base["records"][3],
                            "suite": "delta-local",
                            "host": "DuckDB",
                            "format": "Delta",
                        }
                    ],
                },
                "not valid",
            ),
            (
                "unexpected field",
                {**base, "records": [{**base["records"][0], "wall_ms": 10}]},
                "unexpected fields",
            ),
            (
                "conflicts with not_applicable",
                {
                    **base,
                    "records": [
                        {
                            "suite": "tpcds-sf10",
                            "host": "DuckDB",
                            "format": "Lance",
                            "query": "Q1",
                            "baseline_wall_ms": 10,
                            "scandal_wall_ms": 10,
                            "baseline_cpu_ms": 10,
                            "scandal_cpu_ms": 10,
                            "runs": 3,
                        }
                    ],
                },
                "conflicts with not_applicable",
            ),
        ]
        for name, payload, pattern in cases:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, pattern):
                pages.validate(payload)


class RenderingAndStaleCheck(unittest.TestCase):
    def _assert_internal_links(self, rendered: dict[Path, str]) -> None:
        html_docs = {
            path.name: _Document(text)
            for path, text in rendered.items()
            if path.suffix == ".html"
        }
        for name, doc in html_docs.items():
            self.assertEqual(doc.tables_outside_scroll, 0, f"{name} has table outside scroll container")
            for href in doc.links:
                parsed = urlsplit(href)
                if parsed.scheme:
                    continue
                target_name = parsed.path or name
                if target_name in html_docs:
                    if parsed.fragment:
                        self.assertIn(parsed.fragment, html_docs[target_name].ids, (name, href))

    def test_render_without_delta_and_polars_keeps_groups_separate_and_shows_pending(self) -> None:
        data = pages.validate(_sample_payload(include_delta=False, include_polars=False))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            readme = _seed_marked_files(out)
            rendered = pages.render(out, data, readme=readme)
            pages.update(rendered, check=False)

            index_html = (out / "benchmarks.html").read_text(encoding="utf-8")
            tpch_html = (out / "benchmark-tpch.html").read_text(encoding="utf-8")
            ice_html = (out / "benchmark-iceberg.html").read_text(encoding="utf-8")
            delta_html = (out / "benchmark-delta.html").read_text(encoding="utf-8")
            tpcds_html = (out / "benchmark-tpcds.html").read_text(encoding="utf-8")
            site_index = (out / "index.html").read_text(encoding="utf-8")
            readme_md = readme.read_text(encoding="utf-8")

            # Pending banner is gone when records exist; methodology comes from run.notes.
            self.assertNotIn("Measurements pending", index_html)
            self.assertIn("Simulated S3 note from run.notes.", index_html)

            # Losses are surfaced explicitly alongside wins.
            self.assertIn('class="is-loss">1</span>', index_html)
            self.assertIn("Q18", index_html)
            self.assertIn("0.80×", index_html)
            self.assertIn("is-loss", tpch_html)
            self.assertIn("Join-heavy query with extra decode overhead", tpch_html)

            # Iceberg groups stay separate: 2.00x and 16.00x appear, never their 5.66x cross-table geomean.
            self.assertIn("2.00×", index_html)
            self.assertIn("16.00×", index_html)
            self.assertNotIn("5.66×", index_html)
            self.assertNotIn("5.66×", ice_html)
            self.assertIn('data-bound="1"', ice_html)
            self.assertIn('data-bound="4"', ice_html)

            # Pending Delta and Polars, and unmeasured combinations.
            self.assertIn("Pending measurement against <strong>delta-rs</strong>", delta_html)
            self.assertIn("Pending measurement against <strong>Polars Parquet</strong>", tpch_html)
            self.assertIn("Not measured in this run.", tpcds_html)
            self.assertIn("| DataFusion Delta | pending | pending |", readme_md)
            self.assertIn("| Polars Parquet | pending | pending | not measured | not measured |", readme_md)
            self.assertIn("| TPC-H SF10 | pending | 2.00× |", readme_md)
            self.assertIn("| TPC-H SF10, partitioned by month | pending | 16.00× |", readme_md)
            self.assertIn("benchmark-delta.html", site_index)
            self.assertIn(">pending<", site_index)

            # Stale check catches drift in pages, index.html, and README.md.
            pages.update(rendered, check=True)
            for target in (out / "benchmark-tpch.html", out / "index.html", readme):
                original = target.read_text(encoding="utf-8")
                target.write_text("stale", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "stale files"):
                    pages.update(rendered, check=True)
                target.write_text(original, encoding="utf-8")

            self._assert_internal_links(rendered)

    def test_render_with_delta_and_polars_populated(self) -> None:
        data = pages.validate(_sample_payload(include_delta=True, include_polars=True))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            readme = _seed_marked_files(out)
            rendered = pages.render(out, data, readme=readme)
            pages.update(rendered, check=False)

            index_html = (out / "benchmarks.html").read_text(encoding="utf-8")
            tpch_html = (out / "benchmark-tpch.html").read_text(encoding="utf-8")
            delta_html = (out / "benchmark-delta.html").read_text(encoding="utf-8")
            readme_md = readme.read_text(encoding="utf-8")

            # Delta tables appear per table with delta-rs baseline, never averaged together.
            self.assertIn("DataFusion · Delta · TPC-H SF10", index_html)
            self.assertIn("DataFusion · Delta · ClickBench, 100M rows", index_html)
            self.assertIn("Baseline: delta-rs", delta_html)
            self.assertIn("| TPC-H SF10 | 2.00× | 4.00× |", readme_md)
            self.assertIn("| ClickBench, 100M rows | 3.00× | not measured |", readme_md)

            # Polars groups stay separate, showing Streaming loss (0.80x) and In-memory win (1.50x).
            self.assertIn("Polars · Parquet<small>Streaming</small>", index_html)
            self.assertIn("Polars · Parquet<small>In-memory</small>", index_html)
            self.assertIn("0.80×", tpch_html)
            self.assertIn("1.50×", tpch_html)
            self.assertIn("| Polars Parquet (Streaming) | 0.80× | 2.00× | not measured | not measured |", readme_md)
            self.assertIn("| Polars Parquet (In-memory) | 1.50× | not measured | not measured | not measured |", readme_md)

            self._assert_internal_links(rendered)

    def test_committed_site_pages_are_up_to_date_and_links_resolve(self) -> None:
        rendered = pages.render(pages.DOCS, pages.load(pages.DEFAULT_DATA))
        self.assertIn(pages.DOCS / "index.html", rendered)
        self.assertIn(pages.DOCS / "explainer" / "evidence.html", rendered)
        self.assertIn(pages.ROOT / "README.md", rendered)
        pages.update(rendered, check=True)

        site_pages = [
            pages.DOCS / "index.html",
            pages.DOCS / "docs.html",
            pages.DOCS / "explainer" / "evidence.html",
            *[p for p in sorted(rendered.keys()) if p.suffix == ".html" and p.parent == pages.DOCS],
        ]
        parsed_docs: dict[Path, _Document] = {}
        for p in dict.fromkeys(site_pages):
            doc = _Document(p.read_text(encoding="utf-8"))
            self.assertEqual(doc.tables_outside_scroll, 0, f"{p} has table outside scroll container")
            parsed_docs[p] = doc

        for path, doc in parsed_docs.items():
            for href in doc.links:
                url = urlsplit(href)
                if url.scheme:
                    continue
                target_path = (path.parent / url.path).resolve() if url.path else path.resolve()
                self.assertTrue(target_path.is_file(), f"{path.name} -> {href} missing")
                if url.fragment and not (target_path.name == "glossary.html" and url.fragment.startswith("g-")):
                    target_doc = parsed_docs.get(target_path) or _Document(
                        target_path.read_text(encoding="utf-8")
                    )
                    self.assertIn(url.fragment, target_doc.ids, f"{path.name} -> {href} missing anchor")

    def test_cli_render_check_and_validate(self) -> None:
        bench_py = Path(__file__).resolve().parent / "bench.py"
        for args in (["validate"], ["render", "--check"]):
            proc = subprocess.run(
                [sys.executable, str(bench_py), *args],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()

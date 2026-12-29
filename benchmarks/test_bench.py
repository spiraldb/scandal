"""Tests for benchmark results validation, HTML rendering, links, and stale-output checks."""

from __future__ import annotations

import json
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


def _sample_payload() -> dict:
    return {
        "schema_version": 1,
        "run": {
            "date": "2027-01-15",
            "revision": "abcdef123456",
            "hardware": "Test Xeon, local NVMe",
            "workers": 8,
            "notes": ["Synthetic test data only."],
        },
        "not_applicable": [
            {
                "suite": "tpcds-sf10",
                "host": "DuckDB",
                "format": "Lance",
                "reason": "No DuckDB Lance baseline reader.",
            }
        ],
        "records": [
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
                "query": "month-range",
                "group": "Month-partitioned",
                "baseline_wall_ms": 820.0,
                "scandal_wall_ms": 210.0,
                "baseline_cpu_ms": 620.0,
                "scandal_cpu_ms": 240.0,
                "runs": 7,
            },
        ],
    }


class SchemaValidation(unittest.TestCase):
    def test_shipped_results_json_is_valid_and_pending(self) -> None:
        data = pages.load(pages.DEFAULT_DATA)
        self.assertEqual(data.records, ())

    def test_valid_payload_loads_and_computes_speedups(self) -> None:
        data = pages.validate(_sample_payload())
        self.assertEqual(len(data.records), 4)
        q6, q18, q1, ice = data.records
        self.assertAlmostEqual(q6.wall_speedup, 2.0)
        self.assertEqual(pages.classify(q6.wall_speedup), "win")
        self.assertAlmostEqual(q18.wall_speedup, 0.8)
        self.assertEqual(pages.classify(q18.wall_speedup), "loss")
        self.assertEqual(pages.classify(q1.wall_speedup), "parity")
        self.assertEqual(ice.baseline, "Apache Iceberg Rust")
        self.assertEqual(ice.group, "Month-partitioned")

    def test_rejects_bad_records(self) -> None:
        base = _sample_payload()
        cases = [
            ("wrong schema", {**base, "schema_version": 2}, "schema_version"),
            (
                "duplicate query",
                {**base, "records": [base["records"][0], base["records"][0]]},
                "duplicate record",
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
    def test_populated_render_shows_losses_and_passes_link_check(self) -> None:
        data = pages.validate(_sample_payload())
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            rendered = pages.render(out, data)
            pages.update(rendered, check=False)

            index_html = (out / "benchmarks.html").read_text(encoding="utf-8")
            tpch_html = (out / "benchmark-tpch.html").read_text(encoding="utf-8")
            ice_html = (out / "benchmark-iceberg.html").read_text(encoding="utf-8")

            # Losses are surfaced explicitly alongside wins.
            self.assertIn("1</span> /", index_html)
            self.assertIn('class="is-loss">1</span>', index_html)
            self.assertIn("Q18", index_html)
            self.assertIn("0.80×", index_html)
            self.assertIn("is-loss", tpch_html)
            self.assertIn("Join-heavy query with extra decode overhead", tpch_html)
            self.assertIn("Month-partitioned", ice_html)
            self.assertIn("Not applicable", (out / "benchmark-tpcds.html").read_text(encoding="utf-8"))

            # Stale check succeeds when up to date and fails on any edit.
            pages.update(rendered, check=True)
            (out / "benchmark-tpch.html").write_text("stale", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "stale files"):
                pages.update(rendered, check=True)

            # All internal benchmark links resolve to existing pages and IDs.
            docs_map = {path.name: _Document(html) for path, html in rendered.items()}
            for name, doc in docs_map.items():
                for href in doc.links:
                    parsed = urlsplit(href)
                    if parsed.scheme:
                        continue
                    target_name = parsed.path or name
                    if target_name in docs_map:
                        if parsed.fragment:
                            self.assertIn(parsed.fragment, docs_map[target_name].ids, (name, href))

    def test_committed_site_pages_are_up_to_date_and_links_resolve(self) -> None:
        rendered = pages.render(pages.DOCS, pages.load(pages.DEFAULT_DATA))
        pages.update(rendered, check=True)

        site_pages = [
            pages.DOCS / "index.html",
            pages.DOCS / "docs.html",
            *sorted(rendered.keys()),
        ]
        parsed_docs = {p.name: _Document(p.read_text(encoding="utf-8")) for p in site_pages}
        for name, doc in parsed_docs.items():
            for href in doc.links:
                url = urlsplit(href)
                if url.scheme:
                    continue
                target_path = pages.DOCS / (url.path or name)
                self.assertTrue(target_path.is_file(), f"{name} -> {href} missing")
                if url.fragment:
                    target_doc = parsed_docs.get(target_path.name) or _Document(
                        target_path.read_text(encoding="utf-8")
                    )
                    self.assertIn(url.fragment, target_doc.ids, f"{name} -> {href} missing anchor")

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

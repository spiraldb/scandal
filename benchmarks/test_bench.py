"""Tests for benchmark results validation, Markdown rendering, links, and stale-output checks."""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from urllib.parse import urlsplit

import pages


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
    def test_markdown_tables_and_stale_outputs(self) -> None:
        data = pages.validate(_sample_payload())
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            readme = out / "README.md"
            readme.write_text(f"Intro\n{pages.BENCH_START}\nold\n{pages.BENCH_END}\nEnd\n")
            rendered = pages.render(out, data, readme=readme)
            index = out / "reference/benchmarks.md"
            suites = index.with_suffix("")
            tpch = suites / "tpch-sf10.md"
            self.assertIn("Simulated S3 note from run.notes.", rendered[index])
            self.assertIn("| TPC-H SF10 | 1 | 1 | 1 |", rendered[index])
            self.assertIn("| Q18 | 0.80× | Join-heavy query with extra decode overhead |", rendered[index])
            self.assertIn("| Q18 | 200.0 | 250.0 | 0.80× | 1,400 | 1,600 | 0.88× |", rendered[tpch])
            self.assertIn("Not measured in this run.", rendered[suites / "tpcds-sf10.md"])
            self.assertIn("Pending measurement.", rendered[suites / "delta-local.md"])
            self.assertIn("| Delta, DataFusion (delta-rs) | pending | – | pending |", rendered[readme])
            self.assertTrue(rendered[readme].startswith("Intro\n"))
            self.assertTrue(rendered[readme].endswith("\nEnd\n"))

            pages.update(rendered)
            for target in (index, tpch, readme):
                target.write_text("stale")
                with self.assertRaisesRegex(ValueError, "stale files"):
                    pages.update(rendered, check=True)
                self.assertEqual(target.read_text(), "stale")
                self.assertEqual(pages.update(rendered), [target])

    def test_layouts_and_polars_modes_keep_separate_means(self) -> None:
        data = pages.validate(_sample_payload(include_delta=True, include_polars=True))
        files = pages.render(Path("docs"), data)
        index = files[Path("docs/reference/benchmarks.md")]
        wall, cpu = index.split("## CPU time speedup")
        self.assertIn("| DataFusion Parquet | 1.17× |", wall)
        self.assertIn("| DataFusion Parquet | 1.21× |", cpu)
        self.assertIn("| Polars Parquet · Streaming | 0.80× |", wall)
        self.assertIn("| Polars Parquet · In-memory | 1.50× |", wall)
        self.assertIn("| DataFusion Delta · TPC-H SF10 | — | — | — | — | — | — | 2.00× | 4.00× |", wall)
        self.assertNotIn("5.66×", wall)
        delta = files[Path("docs/reference/benchmarks/delta-local.md")]
        self.assertEqual(delta.count("| Query |"), 1)
        self.assertIn("delta-rs", delta)
        self.assertIn("| ClickBench, 100M rows · Q1 |", delta)
        self.assertIn("| TPC-H SF10 · Q1 |", delta)

    def test_committed_pages_and_links(self) -> None:
        files = pages.render()
        pages.update(files, check=True)
        self.assertIn(pages.ROOT / "README.md", files)
        index = pages.DOCS / "reference/benchmarks.md"
        suites = {index.with_suffix("") / f"{key}.md" for key in pages.SUITE_BY_ID}
        suites.add(index.with_suffix("") / "iceblood.md")
        for source in suites | {index}:
            targets = set()
            for href in re.findall(r"\]\(([^)]+)\)", files[source]):
                url = urlsplit(href)
                if not url.scheme:
                    self.assertFalse(url.fragment, href)
                    targets.add((source.parent / url.path).resolve())
            self.assertEqual(targets, suites if source == index else {index})
        slow = files[index].split("## Ten lowest")[1].split("## Method")[0]
        self.assertEqual(slow.count("× |"), 10)
        self.assertEqual(slow.count("join order"), 4)
        self.assertRegex(slow, r"\| DuckDB \| Vortex \| Q72 \| [0-9.]+× \| — \|")

    def test_iceblood_archive_round_trip(self) -> None:
        driver = pages.ROOT / "crates/scandal-c/iceblood/clickbench.py"
        archive = pages.ROOT / "benchmarks/iceblood.json"
        data = json.loads(archive.read_text())
        config = data["config"].copy()
        options = []
        for key in ("date", "revision", "build_revision"):
            options.extend(["--" + key.replace("_", "-"), config.pop(key)])
        config.pop("iceblood")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config.update(data=directory, mirror=directory)
            (root / "config.json").write_text(json.dumps(config))
            for sample in data["samples"]:
                row = sample.copy()
                folder = root / row["storage"]
                folder.mkdir(exist_ok=True)
                if "requested_bytes" in row:
                    row["transferred_bytes"] = row.pop("requested_bytes")
                name = f"{row['query']}-{row['reader']}-{row['rep']}.json"
                (folder / name).write_text(json.dumps(row))
            rebuilt = root / "archive.json"
            cmd = [sys.executable, "-B", driver]
            subprocess.run([*cmd, "archive", root, rebuilt, *options], check=True)
            self.assertEqual(json.loads(rebuilt.read_text()), data)
            page = pages.DOCS / "reference/benchmarks/iceblood.md"
            self.assertEqual(subprocess.check_output([*cmd, "report", rebuilt]), page.read_bytes())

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

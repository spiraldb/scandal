"""Offline checks against recorded measurements and a disposable publication tree."""
import io
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import measurements as m
import publish
import runner
from suites import jobs


class Measurements(unittest.TestCase):
    def test_historical_results(self):
        archive = json.loads(publish.ARCHIVE.read_text())
        results = publish.selected({meta["suite"]: name for name, meta in archive.items()})
        self.assertEqual(results["sql"]["data"]["rules_off"], {})
        headline = publish.headline(results["sql"])
        self.assertIn("| 0.910 | 0.997 | 1.084 | 1.004 |", headline)
        self.assertIn("| 0.771 | 0.820 | 1.103 | 1.022 |", headline)
        self.assertEqual(results["sql"]["data"]["summary"]["TPC-H SF1"]["df-vx"]["slower"], 16)
        self.assertEqual(results["storage"]["data"]["CB-Q2"]["scandal"], [117.517, 0, 100, 3286191, 90])
        self.assertIsNone(results["taxi"]["data"]["pairs"]["duck-vx"]["s3"][2][0])
        self.assertEqual(results["scaling"]["data"]["duck-vx"][-1], [1.508459, 2.007958])

    def test_reader_and_optimizer_baselines_are_distinct(self):
        # Use a fixed capture. A new published run may have very different timings.
        folder = m.DOCS / "measurements/xeon-20261216-8cb0c595-sql/sql"
        _, data = publish.load_run(folder, "sql", publishing=True)
        self.assertEqual(set(data["rules_off"]), set(m.QUERIES))
        self.assertEqual(data["rules_off"]["CB-Q1"][0], 8.832)
        self.assertEqual(data["rules_off"]["CB-Q24"][1], 38.638)
        self.assertEqual(data["local"]["df"]["CB-Q24"][3], 12.429)
        self.assertNotEqual(data["local"]["df"]["CB-Q24"][2], 38.638)

    def test_taxi_range_excludes_first_round(self):
        folder = m.DOCS / "measurements/xeon-20261216-8cb0c595-taxi/taxi"
        _, data = publish.load_run(folder, "taxi", publishing=True)
        warm = data["warm_ranges"]["s3/limit/DF"]
        self.assertEqual(warm["df-parquet"], [112.707, 257.994])
        self.assertEqual(warm["scandal-df-parquet+opt"], [52.796, 201.249])

    def test_probe_warm_median_and_full_sequence(self):
        rows = m.probes(m.DOCS / "measurements/xeon-20261216-8cb0c595-probes/probes/probes.txt")
        vortex = rows["Vortex"]
        self.assertAlmostEqual(vortex["speedup"], 33.97 / 1.01)
        self.assertAlmostEqual(vortex["uncached_total_ms"] / vortex["total_ms"], 381.03 / 157.54)

    def test_incomplete_duplicate_and_stale_sql(self):
        lines = (m.DOCS / "qualification/tokio-turns/warm.csv").read_text().splitlines()
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "warm.csv"
            for sample, reason in [
                (lines[:-1], "SQL pairs mismatch"),
                (lines + [lines[1]], "duplicate pair"),
                ([lines[0], lines[1].replace("133.053", "888.000", 1)], "stale median"),
            ]:
                with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                    path.write_text("\n".join(sample))
                    m.xeon(path, 5)

    def test_current_duckdb_requires_four_readers_and_consistent_settings(self):
        log = """=== DuckDB v2.0 TPC-H SF=1 (1q) (threads=8, iters=3, med ms) ===
Q6 duckdb-pq samples_ms=[1,2,3]
Q6 scandal-pq samples_ms=[5,2,3]
Q6 vortex-v1 samples_ms=[2,3,4]
Q6 scandal-vx samples_ms=[3,4,5]
"""
        def parse(text):
            return m.scaling_report.duck_medians(io.StringIO(text), 3, 8, current=True)
        self.assertEqual(parse(log)["Q6"]["scandal-pq"], 3)
        for invalid in (log.replace("threads=8", "threads=4"), log.replace("scandal-pq", "scandal-pq+opt"),
                        log.replace("[5,2,3]", "[5,2]"), log.replace("[5,2,3]", "[NaN,2,3]")):
            with self.subTest(log=invalid), self.assertRaises(ValueError):
                parse(invalid)

    def test_partial_sql_is_only_for_local_comparisons(self):
        with self.assertRaisesRegex(ValueError, "publication query list"):
            m.read("sql", None, dict(rounds=3, queries=["Q6"], hosts=["df"]), publishing=True)


class Runner(unittest.TestCase):
    def test_dry_run_expands_all_jobs_without_building(self):
        cmd = [sys.executable, str(publish.HERE / "bench.py"), "run", "publication", "--dry-run"]
        lines = subprocess.check_output(cmd, text=True).splitlines()
        expected = {"sql": 2, "scaling": 8, "taxi": 12, "storage": 1, "merge": 2, "probes": 1}
        outputs = {(line.split()[0], line.split()[-1]) for line in lines}
        self.assertEqual(len(lines), len(outputs))
        self.assertEqual({k: sum(s == k for s, _ in outputs) for k in expected}, expected)
        self.assertTrue(any("taxi_duck 5 s3 selective" in line for line in lines))

    def test_compare_rejects_changed_inputs(self):
        meta = dict(workers=8, queries=["Q6"], hosts=["df"], rounds=3, platform="Linux",
                    cpus=[1, 2], profile="samply", inputs={"fixture": "original"})
        other = dict(meta, inputs={"fixture": "different"})
        with patch.object(runner, "load_run", side_effect=[(meta, {}), (other, {})]):
            with self.assertRaisesRegex(ValueError, "incomparable inputs"):
                runner.compare("old", "new")


class Publication(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        docs = root / "docs"
        docs.mkdir()
        (docs / "measurements").mkdir()
        (docs / "qualification").symlink_to(m.DOCS / "qualification")
        (docs / "measurements/m5-storage").symlink_to(m.DOCS / "measurements/m5-storage")
        for file in ("README.md", "docs/BENCHMARKS.md", "docs/docs.html"):
            shutil.copyfile(m.ROOT / file, root / file)
        self.index = root / "published.json"
        archive = json.loads(publish.ARCHIVE.read_text())
        self.original = {meta["suite"]: name for name, meta in archive.items()}
        self.index.write_text(publish.encode(self.original))
        self.destination = docs / "measurements/test"
        run = root / "runs/test"
        self.source = run / "taxi"
        self.source.mkdir(parents=True)
        (run / "run.json").write_text('["taxi"]')
        meta = dict(version=1, suite="taxi", rounds=5, label="Replayed samples", commands=[], files={}, binaries={})
        for job in jobs("taxi", meta, "<mirror>"):
            original = job.filename.replace("local-", "").replace("s3-", "remote-")
            sample = self.source / job.filename
            shutil.copyfile(m.DOCS / "qualification/v1" / original, sample)
            meta["files"][job.filename] = publish.sha256(sample)
            meta["commands"].append([job.binary, *job.args])
            meta["binaries"][job.binary] = "0" * 64
        (self.source / "manifest.json").write_text(publish.encode(meta))
        self.enterContext(patch.multiple(publish, ROOT=root, DOCS=docs, RUNS=root / "runs", INDEX=self.index))
        self.enterContext(redirect_stdout(io.StringIO()))

    def test_publish_changes_only_selected_suite_and_renders_from_samples(self):
        (self.source / "summary.json").write_text("ignored")
        publish.publish("test")
        selected = json.loads(self.index.read_text())
        self.assertEqual(selected, dict(self.original, taxi="test"))
        self.assertFalse((self.destination / "taxi/summary.json").exists())
        files = publish.outputs(selected)
        publish.update(files, check=True)
        self.assertIn('measurements/test/taxi/taxi-s3-df-selective.csv', files[publish.DOCS / "docs.html"])
        website = files[publish.DOCS / "results.js"].split("window.scanResults = ", 1)[1].rstrip(";\n")
        self.assertEqual(json.loads(website)["taxi"]["name"], "test")
        with self.assertRaisesRegex(ValueError, "already published"):
            publish.publish("test")
        page = publish.DOCS / "results.md"
        page.write_text("stale")
        with self.assertRaisesRegex(ValueError, "stale files"):
            publish.update(files, check=True)
        self.assertEqual(page.read_text(), "stale")

    def test_reject_tampered_and_unfinished_runs_without_partial_publication(self):
        marker = self.source.parent / "run.json"
        marker.unlink()
        with self.assertRaises(FileNotFoundError):
            publish.publish("test")
        marker.write_text('["taxi"]')
        (self.source / "taxi-s3-df-selective.csv").write_text("changed")
        with self.assertRaisesRegex(ValueError, "changed measurement"):
            publish.publish("test")
        self.assertFalse(self.destination.exists())
        self.assertEqual(json.loads(self.index.read_text()), self.original)

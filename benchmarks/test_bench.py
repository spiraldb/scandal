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
import v2
from suites import jobs


class Measurements(unittest.TestCase):
    def test_historical_results(self):
        archive = json.loads(publish.ARCHIVE.read_text())
        results = publish.selected({meta["suite"]: name for name, meta in archive.items()})
        headline = publish.headline(results["sql"])
        self.assertIn("| 0.910 | 0.997 | 1.084 | 1.004 |", headline)
        self.assertIn("| 0.771 | 0.820 | 1.103 | 1.022 |", headline)
        self.assertEqual(results["sql"]["data"]["summary"]["TPC-H SF1"]["df-vx"]["slower"], 16)
        self.assertEqual(results["storage"]["data"]["CB-Q2"]["scandal"], [117.517, 0, 100, 3286191, 90])
        self.assertIsNone(results["taxi"]["data"]["pairs"]["duck-vx"]["s3"][2][0])
        self.assertEqual(results["scaling"]["data"]["duck-vx"][-1], [1.508459, 2.007958])

    def test_pinned_cores_preserves_coverage_and_sums_query_medians(self):
        source = m.DOCS / "measurements/xeon-20261217-cores/samples.csv"
        panels = m.pinned_cores(source)
        duck = panels["duck-vx"]
        for panel in panels.values():
            for query in panel.values():
                self.assertEqual(set(query), {"cores", "scandal", "native"})
                self.assertEqual(query["cores"], [1, 2, 4, 6, 8, 12, 16])
        self.assertAlmostEqual(duck["Q12"]["scandal"][-1], 135.617789)
        self.assertAlmostEqual(duck["SF10"]["scandal"][-1], 380.834946)
        self.assertAlmostEqual(duck["CB-Q23"]["native"][1], 225.052392)

    def test_reject_incomplete_or_duplicate_pinned_sweep(self):
        lines = (m.DOCS / "measurements/xeon-20261217-cores/samples.csv").read_text().splitlines()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            for rows, reason in [(lines[:-1], "missing"), (lines + [lines[1]], "duplicate"),
                                 (lines + [lines[1].replace(",native,", ",extra,")], "unexpected")]:
                path.write_text("\n".join(rows))
                with self.assertRaisesRegex(ValueError, reason):
                    m.pinned_cores(path)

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
        for name in ("m5-storage", "xeon-20261217-cores", "xeon-20261219-cores", "xeon-20261219-v2"):
            (docs / "measurements" / name).symlink_to(m.DOCS / "measurements" / name)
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
        records = json.loads(website)
        self.assertEqual(records["taxi"]["source"], "measurements/test/taxi/manifest.json")
        for record in records.values():
            self.assertTrue({"name", "revision", "recorded_in"}.isdisjoint(record))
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


class BenchmarksV2(unittest.TestCase):
    def test_build_covers_all_pillars_and_naming_conventions(self):
        archive = json.loads(publish.ARCHIVE.read_text())
        results = publish.selected({meta["suite"]: name for name, meta in archive.items()})
        payload = v2.build(results, docs_dir=m.DOCS)
        self.assertEqual(
            set(payload),
            {"meta", "datasets", "scoreboard", "sql", "storage", "scaling", "primitives", "runtime"},
        )
        # Ensure strict JSON with no NaN/Infinity.
        encoded = publish.encode(payload)
        self.assertEqual(json.loads(encoded)["meta"]["parity_band"], 0.03)
        self.assertIn("DS-Q*", payload["meta"]["naming"])
        self.assertEqual(len(payload["datasets"]), 11)

        # Scoreboard matrix has all 5 rows with expected coverage.
        matrix = {row["id"]: row for row in payload["scoreboard"]["matrix"]}
        self.assertEqual(
            list(matrix),
            ["tpch_sf1", "cb_real", "layout_rg1m", "hippodrome_s3", "cores_16"],
        )
        self.assertIsNone(matrix["hippodrome_s3"]["cells"]["duck-pq"])
        self.assertIsNone(matrix["hippodrome_s3"]["cells"]["duck-vx"])
        for key in ("df-pq", "df-vx", "duck-pq", "duck-vx"):
            self.assertIsNotNone(matrix["cores_16"]["cells"][key])
            self.assertEqual(matrix["cores_16"]["cells"][key]["n"], 1)

        # Shorthand query names across TPC-H, ClickBench, Hippodrome, and core scaling.
        self.assertEqual(payload["sql"]["tpch_sf1"]["queries"], [f"H-Q{n}" for n in range(1, 23)])
        self.assertEqual(payload["sql"]["clickbench_43q"]["queries"], [f"CB-Q{n}" for n in range(43)])
        self.assertEqual(len(payload["primitives"]["hippodrome"]["stores"]["s3_30ms"]), 9)
        self.assertTrue(all(r["query"].startswith("HIP-") for r in payload["primitives"]["hippodrome"]["stores"]["s3_30ms"]))
        self.assertEqual(set(payload["scaling"]["pinned_cores"]["panels"]), {"duck-pq", "duck-vx", "df-pq", "df-vx"})
        self.assertIn("H-Q1", payload["scaling"]["pinned_cores"]["panels"]["df-pq"])
        self.assertIn("SF10", payload["scaling"]["pinned_cores"]["panels"]["df-vx"])

        # All 5 pillar subsections populated.
        self.assertEqual(len(payload["storage"]["s3_work"]["items"]), 3)
        self.assertEqual(payload["storage"]["latency_sweep"]["ttfb_ms"], [0, 5, 30, 100])
        self.assertEqual(len(payload["storage"]["cold_nvme"]["rows"]), 16)
        self.assertEqual(len(payload["storage"]["duckdb_s3_5way"]["queries"]), 5)
        self.assertEqual(len(payload["scaling"]["layout_rg"]["queries"]), 6)
        self.assertTrue(payload["scaling"]["wide_schema"]["rows"])
        self.assertTrue(payload["scaling"]["memory_budget"]["suite2"])
        self.assertTrue(payload["scaling"]["memory_budget"]["suite3"])
        self.assertEqual(len(payload["primitives"]["selectivity_sweep"]["selectivities"]), 9)
        self.assertEqual(len(payload["primitives"]["pushdowns"]["nvme"]), 5)
        self.assertEqual(len(payload["primitives"]["pushdowns"]["s3_30ms"]), 5)
        self.assertEqual(len(payload["primitives"]["nested_s3"]["workloads"]), 4)
        self.assertEqual(len(payload["primitives"]["lsm_compaction"]["vortex_4way"]), 6)
        self.assertEqual(len(payload["primitives"]["probes"]["strategies"]), 6)
        self.assertEqual(payload["primitives"]["iceberg_deletes"]["delete_pcts"], [0, 1, 10, 50])
        self.assertEqual(len(payload["runtime"]["concurrent"]["rows"]), 6)
        self.assertTrue(payload["runtime"]["kv_cache"]["rows"])

    def test_summarize_pairs_parity_band(self):
        summary = v2.summarize_pairs([(100.0, 96.0), (100.0, 98.0), (100.0, 102.0), (100.0, 105.0)])
        self.assertEqual((summary["wins"], summary["parity"], summary["losses"], summary["n"]), (1, 2, 1, 4))

    def test_verify_manifest_rejects_missing_and_tampered_files(self):
        src = m.DOCS / v2.V2_REL
        with tempfile.TemporaryDirectory() as tmp:
            dst = Path(tmp) / "v2"
            shutil.copytree(src, dst)
            self.assertEqual(len(v2.verify_manifest(dst)["files"]), 21)

            target = dst / "runtime.txt"
            target.write_text("tampered")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                v2.verify_manifest(dst)

            target.unlink()
            with self.assertRaisesRegex(ValueError, "missing v2 measurement file"):
                v2.verify_manifest(dst)

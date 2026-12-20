"""Study links and the integrity of the recorded comparisons."""

import csv
import json
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import experiments
import measurements
import publish


class Document(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.links = []
        self.ids = set()
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "id" in attrs:
            if attrs["id"] in self.ids:
                raise ValueError(f"duplicate id {attrs['id']}")
            self.ids.add(attrs["id"])
        if tag == "a":
            self.links.append(urlsplit(attrs["href"]))


class Studies(unittest.TestCase):
    def test_every_study_link_including_integrations_resolves(self):
        docs = measurements.DOCS
        outputs = publish.outputs(json.loads(publish.INDEX.read_text()))
        pages = {path.name: Document(html) for path, html in outputs.items() if path.match("benchmark*.html")}
        targets = {link.path for link in pages["benchmarks.html"].links}
        self.assertFalse(set(pages) - {"benchmarks.html"} - targets)
        for name, page in pages.items():
            for link in page.links:
                if link.scheme:
                    continue
                path = docs / (link.path or name)
                self.assertTrue(path.is_file(), (name, link))
                if link.fragment:
                    target = pages.get(path.name) or Document(path.read_text())
                    self.assertIn(link.fragment, target.ids, (name, link))

    def test_paired_runs_require_unique_rounds_and_capped_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with (experiments.FOLDER / "datafusion.csv").open() as stream:
                rows = list(csv.DictReader(stream))
            source = directory / "datafusion.csv"
            for error in ("request cap exceeded", "invalid study sample"):
                with self.subTest(error=error):
                    trial = next(r for r in rows if r["storage"] == "capped")
                    changed = dict(trial, peak="5")
                    data = [changed] if error == "request cap exceeded" else [trial, trial]
                    with source.open("w") as out:
                        writer = csv.DictWriter(out, fieldnames=trial)
                        writer.writeheader()
                        writer.writerows(data)
                    with (
                        patch.object(experiments, "FOLDER", directory),
                        self.assertRaisesRegex(ValueError, error),
                    ):
                        experiments.trials()

    def test_clickbench_failure_is_not_silently_dropped(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "clickbench_43q_df.txt").write_text("cb43_err host=df query=CB-Q0 engine=df-parquet\n")
            with self.assertRaisesRegex(ValueError, "failed ClickBench"):
                measurements.clickbench(path, "unused")

    def test_control_cannot_stand_in_for_missing_pushdown_trials(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for name in ("datafusion.csv", "duckdb.csv"):
                data = (experiments.FOLDER / name).read_text()
                if name == "datafusion.csv":
                    data = data.replace(",pushdown,", ",extra-control,")
                (folder / name).write_text(data)
            with (
                patch.object(experiments, "FOLDER", folder),
                self.assertRaisesRegex(ValueError, "incomplete DataFusion"),
            ):
                experiments.trials()

    def test_primary_comparison_keeps_pushdown_even_when_slower(self):
        df, duck = experiments.trials()
        for reader, elapsed in (("native", 10000), ("pushdown", 16000), ("scandal", 8000)):
            for row in experiments.samples(df, "parquet", reader, "sum"):
                row.update(total_us=str(elapsed), plan_us="2000")
        for reader, elapsed in (("native", 4), ("pushdown", 5), ("scandal", 3)):
            duck["vortex", reader] = dict.fromkeys(experiments.ROUNDS, elapsed)
        with patch.object(experiments, "comparison", return_value="") as render:
            study = experiments.aggregate(df, duck)
        results = {(p.label, p.case): p.ratio for p in render.call_args.args[0]}
        self.assertEqual(results["DataFusion", "Parquet"], 1.6)
        self.assertEqual(results["DuckDB", "Vortex"], 1.25)
        self.assertIn("14.00 ms", study.overview)
        self.assertIn("6.00 ms", study.overview)

    def test_setup_and_first_query_are_combined_before_taking_median(self):
        df, _ = experiments.trials()
        rows = experiments.samples(df, "parquet", "native", "narrow", phase="first")
        for row, (setup, total) in zip(rows, [(2, 9), (8, 6), (9, 3)] * 3, strict=True):
            row.update(setup_us=str(setup * 1000), total_us=str(total * 1000))
        with patch.object(experiments, "comparison", return_value="") as render:
            experiments.projection(df)
        pair = next(
            p for p in render.call_args.args[0] if p.label == "Parquet · 2 cols" and p.case == "Setup + first"
        )
        self.assertCountEqual(pair.baseline, [11, 14, 12] * 3)

    def test_remote_setup_uses_only_round_one_and_preserves_absent_reader(self):
        record = publish.selected(json.loads(publish.INDEX.read_text()))["taxi"]
        data = record["data"]
        path = measurements.DOCS / record["directory"] / data["files"]["s3/selective/DuckDB"]
        with path.open() as stream:
            first = next(
                row
                for row in csv.DictReader(stream)
                if row["round"] == "1" and row["engine"] == "scandal-duckdb-vortex"
            )
        baseline, scan = data["startup"]["duck-vx"]["s3"][1]
        self.assertIsNone(baseline)
        self.assertEqual(scan, (int(first["setup_us"]) + int(first["total_us"])) / 1000)

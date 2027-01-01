"""Checks for the SF10 page's paired samples and answer verification."""
import json
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import nested_page
import nested_run


class NestedResultsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.samples = list(map(json.loads, nested_page.SAMPLES.read_text().splitlines()))

    def test_incomplete_or_repeated_rounds(self):
        rows = self.samples
        self.assertEqual(len(list(nested_page.pairs(rows))), 12)
        with self.assertRaisesRegex(ValueError, "incomplete nested pairs"):
            list(nested_page.pairs(rows[1:]))
        with self.assertRaisesRegex(ValueError, "duplicate nested round"):
            list(nested_page.pairs(rows + rows[:1]))

    def test_agreement_within_one_format_is_not_enough(self):
        rows = [dict(row, answer="0" * 64) if row["format"] == "vortex" else row
                for row in self.samples]
        with self.assertRaisesRegex(ValueError, "answer mismatch"):
            list(nested_page.pairs(rows))

    def test_repeat_starts_with_opposite_reader_after_odd_pair_count(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for shard in ("00", "01"):
                (root / shard).mkdir()
                (root / shard / "order_lines.parquet").touch()
            work = root / "work"
            work.mkdir()
            args = SimpleNamespace(host="datafusion", format="parquet", workers=8, data=root,
                                   suite="nested", query="N3", after=5, reps=5)
            with patch.object(nested_run.run, "sample", return_value={"answer": "a" * 64}) as sample:
                rows = list(nested_run.compare(args, work))
            self.assertEqual(sample.call_count, 12)  # includes the unreported warm-up pair
            self.assertEqual([(r["query"], r["round"], r["reader"]) for r in rows],
                             [("N3", i, reader) for i in range(6, 11)
                              for reader in (["scandal", "parquet"] if i % 2 else ["parquet", "scandal"])])

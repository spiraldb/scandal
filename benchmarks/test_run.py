import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import pages


class RunnerTest(unittest.TestCase):
    def test_resume_and_compare(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "00").mkdir()
            (root / "00/lineitem.parquet").touch()
            binary = root / "compare"
            binary.write_text("""#!/bin/sh
echo sample,1000000,2000000,1,2,3
echo same > "$SCANDAL_ANSWER"
""")
            binary.chmod(0o755)
            log, records = root / "runs", root / "records"
            cmd = [sys.executable, Path(__file__).with_name("run.py"), "--data", root,
                   "--bin", root, "--host", "datafusion", "--format", "parquet",
                   "--suite", "tpch", "--queries", "Q6", "--output", log, "--reps", "2"]
            subprocess.run(cmd, check=True, capture_output=True)
            lines = log.read_bytes().splitlines(keepends=True)
            self.assertEqual([json.loads(line)["reader"] for line in lines],
                             ["scandal", "parquet", "parquet", "scandal"])
            log.write_bytes(b"".join(lines[:3]) + b'{"part')
            subprocess.run(cmd + ["--records", records], check=True, capture_output=True)
            self.assertEqual(log.read_bytes(), b"".join(lines))
            self.assertEqual(pages.load(records).records[0].runs, 2)
            again = root / "again"
            reuse = cmd + ["--baselines", log, "--output", again]
            subprocess.run(reuse, check=True, capture_output=True)
            self.assertEqual({json.loads(line)["reader"] for line in again.read_bytes().splitlines()},
                             {"scandal"})
            binary.write_text(binary.read_text().replace("same", "different"))
            again.unlink()
            result = subprocess.run(reuse, capture_output=True)
            self.assertIn(b"answer mismatch", result.stderr)
            result = subprocess.run(cmd + ["--reps", "3"], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"answer mismatch", result.stderr)

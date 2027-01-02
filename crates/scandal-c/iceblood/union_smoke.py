"""Exercise local schema union with a wider integer in the interior file."""
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb

from check_clickbench import check_start


def check(patched, root):
    narrow = root / "a.parquet"
    wide = root / "b.parquet"
    duckdb.sql(f"COPY (SELECT 7::SMALLINT AS i) TO '{narrow}' (FORMAT PARQUET)")
    duckdb.sql(f"COPY (SELECT 70000::INTEGER AS i) TO '{wide}' (FORMAT PARQUET)")
    sql = f"SELECT COUNT(*), SUM(i) FROM read_parquet(['{narrow}', '{wide}', '{narrow}'])"
    env = dict(os.environ, SCANDAL_TRACE="1", SCANDAL_UNION_SCHEMA="1")
    result = subprocess.run([patched, "--no-init", "--workers", "2", sql],
                            capture_output=True, env=env, timeout=30)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines()[1:] == [b"3,70014"], result.stdout
    check_start(result.stderr, 3)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check(sys.argv[1], Path(directory).resolve())

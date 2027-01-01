"""Run with python3 listing_smoke.py NATIVE_ICEBLOOD PATCHED_ICEBLOOD."""
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "benchmarks"))
from run import storage


def check(native, patched, root):
    bucket = root / "bench"
    bucket.mkdir()
    for name, rows in [("a", "(2), (5)"), ("b", "(11)")]:
        path = bucket / f"{name}.parquet"
        sql = f"COPY (SELECT * FROM (VALUES {rows}) t(i)) TO '{path}' (FORMAT PARQUET)"
        subprocess.run([native, "--no-init", sql], check=True, timeout=30)

    with storage(SimpleNamespace(simulated=True, data=root)) as (endpoint, requests):
        url = endpoint["SCANDAL_S3"]
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env.update(AWS_ENDPOINT_URL=url, AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID="test",
                   AWS_SECRET_ACCESS_KEY="test", SCANDAL_S3_ENDPOINT=url, SCANDAL_TRACE="1")
        files = ", ".join(f"'s3://bench/{name}.parquet'" for name in "aba")
        sql = f"SELECT COUNT(*), SUM(i) FROM read_parquet([{files}])"

        def query():
            requests.clear()
            result = subprocess.run([patched, "--no-init", "--workers", "2", sql],
                                    capture_output=True, env=env, timeout=30)
            assert requests and None not in requests, (requests, result.stderr)
            return result

        result = query()
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines()[1:] == [b"5,25"], result.stdout
        # One completed totals scan must cover all three occurrences.
        assert result.stderr.count(b"scandal total_rows=") == 1, result.stderr
        assert b"scandal total_rows=5 file=" in result.stderr, result.stderr

        (bucket / "b.parquet").write_bytes(b"invalid trailer")
        result = query()
        assert result.returncode > 0 and b"ScanDAL" in result.stderr, result.stderr


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check(*sys.argv[1:], Path(directory).resolve())

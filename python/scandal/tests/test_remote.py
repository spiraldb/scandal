"""All endpoints, including the signed S3 client, use the loopback mirror."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import os
import subprocess
import sys
import unittest

import polars as pl
from polars.testing import assert_frame_equal

import scandal

ROOT = Path(__file__).resolve().parents[3]
spec = spec_from_file_location("mirror", ROOT / "benchmarks/run.py")
mirror = module_from_spec(spec)
spec.loader.exec_module(mirror)


class Remote(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.bucket = root / "bench"
        self.bucket.mkdir()
        self.frame = pl.DataFrame({"id": [1, None, 2]})
        for i in range(3):
            self.frame.write_parquet(self.bucket / f"{i}.parquet")
        env, self.requests = self.enterContext(mirror.storage(SimpleNamespace(data=root, simulated=True)))
        self.url = env["SCANDAL_S3"]
        self.options = {"aws_endpoint": self.url, "aws_allow_http": "true", "aws_region": "us-east-1"}

    def test_http_and_local(self):
        path = self.bucket / "0.parquet"
        paths = [path, self.url + "/bench/1.parquet", path.as_uri()]
        assert_frame_equal(scandal.scan_parquet(paths).collect(), pl.concat([self.frame] * 3))
        self.frame.write_ipc(self.bucket / "data.arrow")
        assert_frame_equal(scandal.scan_arrow(self.url + "/bench/data.arrow").collect(), self.frame)
        self.assertTrue(self.requests)

    def test_waiting_scans_leave_threads_for_reads(self):
        path = self.bucket / "large" / "0.parquet"
        path.parent.mkdir()
        rows = pl.int_range(400_000, eager=True)
        pl.DataFrame({c: rows.hash(i) for i, c in enumerate("abcd")}).write_parquet(path, row_group_size=50_000)
        # In a child process, because threads that never yield cannot be interrupted.
        code = f"""if True:
            import polars as pl, scandal
            scan = lambda c: scandal.scan_parquet("{self.url}/bench/large/0.parquet").filter(pl.col(c) > 9)
            frames = pl.collect_all([scan(c) for c in "abcdabcd"], engine="streaming")
            assert all(f.height == 400_000 for f in frames), frames"""
        subprocess.run([sys.executable, "-c", code], check=True, timeout=30,
                       env=dict(os.environ, POLARS_MAX_THREADS="2"))

    def test_listing_and_credentials(self):
        secret = "private-test-value"
        calls = []

        def credentials():
            calls.append(1)
            return {"aws_access_key_id": "test", "aws_secret_access_key": secret}, None

        args = dict(storage_options=self.options, credential_provider=credentials)
        for path in ("s3://bench/*.parquet", "s3://bench/"):
            frame = scandal.scan_parquet(path, **args)
            self.assertNotIn(secret, repr(frame) + frame.explain())
            assert_frame_equal(frame.collect(), pl.concat([self.frame] * 3))
        self.assertEqual(len(calls), 2)
        with pl.Config(default_credential_provider=credentials):
            options = dict(aws_endpoint=self.url, allow_http="true", AWS_PROFILE="test")
            frame = scandal.scan_parquet("s3://bench/0.parquet", storage_options=options)
            assert_frame_equal(frame.collect(), self.frame)
        (self.bucket / "with spaces").mkdir()
        self.frame.write_parquet(self.bucket / "with spaces" / "x.parquet")
        frame = scandal.scan_parquet("s3://bench/with spaces/*.parquet", **args)
        assert_frame_equal(frame.collect(), self.frame)

        def failure():
            raise ValueError(secret)

        with self.assertRaises(RuntimeError) as error:
            scandal.scan_parquet("s3://bench/0.parquet", storage_options=self.options,
                                 credential_provider=failure)
        self.assertNotIn(secret, str(error.exception))

    def test_hive_directory_with_spaces(self):
        path = self.bucket / "outside=1" / "my dir" / "k=1"
        path.mkdir(parents=True)
        self.frame.write_parquet(path / "a.parquet")
        frame = scandal.scan_parquet(
            "s3://bench/outside=1/my dir/",
            storage_options=dict(self.options, aws_skip_signature="true"),
        )
        assert_frame_equal(frame.collect(), pl.scan_parquet(path.parent).collect())

    def test_url_validation_precedes_glob(self):
        for path in ("0.parquet?secret", "*.parquet#secret"):
            with self.assertRaisesRegex(RuntimeError, "queries or fragments") as error:
                scandal.scan_parquet(self.url + "/bench/" + path)
            self.assertNotIn("secret", str(error.exception))
        self.assertFalse(self.requests)

    def test_auto_tokens(self):
        for key in ("token", "bearer_token", "BEARER_TOKEN"):
            options = {"google_base_url": self.url, key: "test-only"}
            frame = scandal.scan_parquet("gs://bench/0.parquet", storage_options=options)
            assert_frame_equal(frame.collect(), self.frame)

    def test_snapshots(self):
        args = dict(storage_options=dict(self.options, aws_skip_signature="true"))
        for name in ("iceberg", "delta"):
            copytree(ROOT / f"crates/scandal-{name}/tests/data", self.bucket / name)
        delta = scandal.scan_delta("s3://bench/delta/", version=0, **args)
        self.assertEqual(delta.filter(pl.col("old") == 13).select("part").collect().rows(), [(7,)])
        iceberg = scandal.scan_iceberg("s3://bench/iceberg/address", **args)
        self.assertEqual(iceberg.filter(pl.col("part") == 8).collect().height, 0)

    def test_cloud_endpoints(self):
        for scheme, options in (
            ("gs", {"google_base_url": self.url}),
            ("az", {"azure_storage_endpoint": self.url, "azure_storage_account_name": "mirror",
                    "allow_http": "true"}),
        ):
            with self.subTest(scheme=scheme):
                calls = []

                def credentials():
                    calls.append(1)
                    return {"bearer_token": "test-only"}, None

                frame = scandal.scan_parquet(
                    f"{scheme}://bench/0.parquet", storage_options=options,
                    credential_provider=credentials,
                )
                assert_frame_equal(frame.collect(), self.frame)
                self.assertTrue(calls)

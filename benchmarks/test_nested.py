"""Cross-file checks for nested TPC-H. The generator requires Python DuckDB."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

try:
    import duckdb
except ModuleNotFoundError:
    duckdb = None


@unittest.skipIf(duckdb is None, "requires Python DuckDB")
class NestedOrdersTest(unittest.TestCase):
    def test_split_order_and_unaligned_shards(self):
        with tempfile.TemporaryDirectory() as tmp, duckdb.connect(config={"threads": 2}) as db:
            root = Path(tmp)
            # Order 3 has lines in both files, in reverse order. Its only
            # order row is in the second file. Order 1's line is there too.
            for shard, orders, lines in [
                ("00", "(1, '2-HIGH')", "(3, 2)"),
                ("01", "(3, '5-LOW')", "(3, 1), (1, 1)"),
            ]:
                dest = root / "flat" / shard
                dest.mkdir(parents=True)
                db.sql(f"""
                    SELECT * FROM (VALUES {orders}) t(o_orderkey, o_orderpriority)
                """).write_parquet(str(dest / "orders.parquet"))
                db.sql(f"""
                    SELECT *, 1 AS l_quantity, 'MAIL' AS l_shipmode,
                           DATE '1994-01-01' AS l_shipdate, DATE '1994-01-02' AS l_commitdate,
                           DATE '1994-01-03' AS l_receiptdate, '' AS l_comment
                    FROM (VALUES {lines}) t(l_orderkey, l_linenumber)
                """).write_parquet(str(dest / "lineitem.parquet"))

            def generate(output, *args):
                subprocess.run([sys.executable, Path(__file__).with_name("nested.py"),
                                root / output, "--tpch", root / "flat", *args], check=True)
                return root / output / "parquet"

            def read(path):
                return db.sql("""
                    SELECT o_orderkey, list_transform(lines, lambda item: item.number)
                    FROM read_parquet(?)
                """, params=[str(path / "order_lines.parquet")]).fetchall()

            full = generate("full", "--full-tpch")
            self.assertEqual(read(full / "00"), [(1, [1])])
            self.assertEqual(read(full / "01"), [(3, [1, 2])])
            self.assertEqual(read(generate("prefix", "--max-orderkey", "2")), [(1, [1])])

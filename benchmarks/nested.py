"""Build standalone inputs for sql/nested.sql with Python DuckDB."""
import argparse
from pathlib import Path

import duckdb


# Join by key before nesting. A lineitem shard may end in the middle of an order.
ORDERS = """
    SELECT o_orderkey, o_orderpriority,
           list(struct_pack(
               number := l_linenumber,
               quantity := CAST(l_quantity AS INTEGER),
               shipmode := l_shipmode,
               shipdate := l_shipdate,
               commitdate := l_commitdate,
               receiptdate := l_receiptdate,
               comment := l_comment
           ) ORDER BY l_linenumber) AS lines
    FROM read_parquet(?) AS orders
    JOIN read_parquet(?) AS lineitem ON l_orderkey = o_orderkey
    WHERE o_orderkey BETWEEN ? AND ?
    GROUP BY o_orderkey, o_orderpriority
    ORDER BY o_orderkey
"""

# Eight repeating cases and one large outlier per 1,024 rows.
RAGGED = """
    SELECT id,
           CASE
               WHEN id % 1024 = 1023 THEN range(4096)
               WHEN id % 8 IN (0, 4) THEN NULL
               WHEN id % 8 IN (1, 5) THEN []
               WHEN id % 8 = 2 THEN [NULL]
               WHEN id % 8 = 3 THEN [id, id + 1, NULL]
               WHEN id % 8 = 6 THEN [id, NULL, id + 2]
               ELSE [id, id + 1]
           END AS samples,
           CASE id % 8
               WHEN 0 THEN NULL
               WHEN 1 THEN []
               WHEN 2 THEN [10, 11]
               WHEN 3 THEN NULL
               WHEN 4 THEN [5]
               WHEN 5 THEN [7]
               WHEN 6 THEN [7, 8, 9]
               ELSE [NULL]
           END AS weights
    FROM range(1048576) AS t(id)
"""

# Keep a fixed schema across hours, including unqueried siblings of both paths.
EVENTS = """
    SELECT type AS event_type, repo, org, payload
    FROM read_json(?, format='newline_delimited', columns={
        type: 'VARCHAR', repo: 'STRUCT(id BIGINT)', org: 'STRUCT(id BIGINT)',
        payload: 'STRUCT(ref VARCHAR, commits STRUCT(sha VARCHAR, "distinct" BOOLEAN)[],
                         pull_request STRUCT(merged BOOLEAN,
                             labels STRUCT(id BIGINT, color VARCHAR, "default" BOOLEAN)[]))'
    })
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--tpch", type=Path, help="directory containing flat Parquet shards")
    orders = parser.add_mutually_exclusive_group()
    orders.add_argument("--max-orderkey", type=int, default=3_750_000)
    orders.add_argument("--full-tpch", action="store_true",
                        help="nest all orders, writing one file per input orders shard")
    parser.add_argument("--events", nargs="+", help="hourly GH Archive .json.gz files")
    args = parser.parse_args()
    if args.full_tpch and not args.tpch:
        parser.error("--full-tpch requires --tpch")
    folder = args.output / "parquet"
    with duckdb.connect() as db:
        db.execute("SET threads = 2")
        db.execute("SET temp_directory = ?", [str(args.output / "tmp")])

        def write(name, sql, *params):
            path = folder / f"{name}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            db.sql(sql, params=params).write_parquet(str(path), compression="zstd")

        write("ragged", RAGGED)
        if args.tpch:
            lines = str(args.tpch / "**/lineitem.parquet")
            if args.full_tpch:
                shards = sorted(args.tpch.rglob("orders.parquet"))
                if not shards:
                    parser.error("no orders.parquet files found under --tpch")
                for i, shard in enumerate(shards):
                    # Bound the scan of all lineitem files even if the two tables
                    # have different shard boundaries.
                    lo, hi = db.read_parquet(str(shard)).aggregate(
                        "min(o_orderkey), max(o_orderkey)"
                    ).fetchall()[0]
                    write(f"{i:02}/order_lines", ORDERS, str(shard), lines, lo, hi)
            else:
                write("order_lines", ORDERS, str(args.tpch / "**/orders.parquet"),
                      lines, 1, args.max_orderkey)
        if args.events:
            write("events", EVENTS, args.events)


if __name__ == "__main__":
    main()

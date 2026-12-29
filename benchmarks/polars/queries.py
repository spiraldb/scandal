"""TPC-H LazyFrames for a mapping from table names to Polars scans.

Query definitions and parameters follow the repository's
crates/scandal-next-datafusion/examples/queries/tpch.sql.
"""

from datetime import date

import polars as pl
from polars import col


def q1(t):
    return (
        t["lineitem"]
        .filter(col("l_shipdate") <= date(1998, 9, 2))
        .group_by("l_returnflag", "l_linestatus")
        .agg(
            sum_qty=col("l_quantity").sum(),
            sum_base_price=col("l_extendedprice").sum(),
            sum_disc_price=(col("l_extendedprice") * (1 - col("l_discount"))).sum(),
            sum_charge=(
                col("l_extendedprice") * (1 - col("l_discount")) * (1 + col("l_tax"))
            ).sum(),
            avg_qty=col("l_quantity").mean(),
            avg_price=col("l_extendedprice").mean(),
            avg_disc=col("l_discount").mean(),
            count_order=pl.len(),
        )
        .sort("l_returnflag", "l_linestatus")
    )


def q2(t):
    suppliers = (
        t["region"]
        .filter(col("r_name") == "EUROPE")
        .join(t["nation"], left_on="r_regionkey", right_on="n_regionkey")
        .join(t["supplier"], left_on="n_nationkey", right_on="s_nationkey")
        .join(t["partsupp"], left_on="s_suppkey", right_on="ps_suppkey")
    )
    minimum = suppliers.group_by("ps_partkey").agg(cost=col("ps_supplycost").min())
    return (
        t["part"]
        .filter((col("p_size") == 15) & col("p_type").str.ends_with("BRASS"))
        .join(suppliers, left_on="p_partkey", right_on="ps_partkey")
        .join(minimum, left_on="p_partkey", right_on="ps_partkey")
        .filter(col("ps_supplycost") == col("cost"))
        .select(
            "s_acctbal",
            "s_name",
            "n_name",
            "p_partkey",
            "p_mfgr",
            "s_address",
            "s_phone",
            "s_comment",
        )
        .sort(
            "s_acctbal",
            "n_name",
            "s_name",
            "p_partkey",
            descending=[True, False, False, False],
        )
        .head(100)
    )


def q3(t):
    cutoff = date(1995, 3, 15)
    orders = (
        t["customer"]
        .filter(col("c_mktsegment") == "BUILDING")
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .filter(col("o_orderdate") < cutoff)
    )
    return (
        t["lineitem"]
        .filter(col("l_shipdate") > cutoff)
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .group_by("l_orderkey", "o_orderdate", "o_shippriority")
        .agg(revenue=(col("l_extendedprice") * (1 - col("l_discount"))).sum())
        .select("l_orderkey", "revenue", "o_orderdate", "o_shippriority")
        .sort("revenue", "o_orderdate", descending=[True, False])
        .head(10)
    )


def q4(t):
    return (
        t["orders"]
        .filter(col("o_orderdate").is_between(date(1993, 7, 1), date(1993, 10, 1), "left"))
        .join(
            t["lineitem"].filter(col("l_commitdate") < col("l_receiptdate")),
            left_on="o_orderkey",
            right_on="l_orderkey",
            how="semi",
        )
        .group_by("o_orderpriority")
        .agg(order_count=pl.len())
        .sort("o_orderpriority")
    )


def q5(t):
    return (
        t["region"]
        .filter(col("r_name") == "ASIA")
        .join(t["nation"], left_on="r_regionkey", right_on="n_regionkey")
        .join(t["customer"], left_on="n_nationkey", right_on="c_nationkey")
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .filter(col("o_orderdate").is_between(date(1994, 1, 1), date(1995, 1, 1), "left"))
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .join(
            t["supplier"],
            left_on=["l_suppkey", "n_nationkey"],
            right_on=["s_suppkey", "s_nationkey"],
        )
        .group_by("n_name")
        .agg(revenue=(col("l_extendedprice") * (1 - col("l_discount"))).sum())
        .sort("revenue", descending=True)
    )


def q6(t):
    return (
        t["lineitem"]
        .filter(
            col("l_shipdate").is_between(date(1994, 1, 1), date(1995, 1, 1), "left")
            & col("l_discount").is_between(0.05, 0.07)
            & (col("l_quantity") < 24)
        )
        .select(revenue=(col("l_extendedprice") * col("l_discount")).sum())
    )


def q7(t):
    suppliers = (
        t["supplier"]
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .rename({"n_name": "supp_nation"})
    )
    customers = (
        t["customer"]
        .join(t["nation"], left_on="c_nationkey", right_on="n_nationkey")
        .rename({"n_name": "cust_nation"})
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
    )
    return (
        t["lineitem"]
        .filter(col("l_shipdate").is_between(date(1995, 1, 1), date(1996, 12, 31)))
        .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
        .join(customers, left_on="l_orderkey", right_on="o_orderkey")
        .filter(
            ((col("supp_nation") == "FRANCE") & (col("cust_nation") == "GERMANY"))
            | ((col("supp_nation") == "GERMANY") & (col("cust_nation") == "FRANCE"))
        )
        .with_columns(
            l_year=col("l_shipdate").dt.year(),
            volume=col("l_extendedprice") * (1 - col("l_discount")),
        )
        .group_by("supp_nation", "cust_nation", "l_year")
        .agg(revenue=col("volume").sum())
        .sort("supp_nation", "cust_nation", "l_year")
    )


def q8(t):
    orders = (
        t["region"]
        .filter(col("r_name") == "AMERICA")
        .join(t["nation"], left_on="r_regionkey", right_on="n_regionkey")
        .join(t["customer"], left_on="n_nationkey", right_on="c_nationkey")
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .filter(col("o_orderdate").is_between(date(1995, 1, 1), date(1996, 12, 31)))
    )
    suppliers = (
        t["supplier"]
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .rename({"n_name": "nation"})
    )
    return (
        t["part"]
        .filter(col("p_type") == "ECONOMY ANODIZED STEEL")
        .join(t["lineitem"], left_on="p_partkey", right_on="l_partkey")
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
        .with_columns(
            o_year=col("o_orderdate").dt.year(),
            volume=col("l_extendedprice") * (1 - col("l_discount")),
        )
        .group_by("o_year")
        .agg(
            mkt_share=pl.when(col("nation") == "BRAZIL").then(col("volume")).otherwise(0).sum()
            / col("volume").sum()
        )
        .sort("o_year")
    )


def q9(t):
    return (
        t["lineitem"]
        .join(
            t["part"].filter(col("p_name").str.contains("green")),
            left_on="l_partkey",
            right_on="p_partkey",
        )
        .join(
            t["partsupp"],
            left_on=["l_partkey", "l_suppkey"],
            right_on=["ps_partkey", "ps_suppkey"],
        )
        .join(t["supplier"], left_on="l_suppkey", right_on="s_suppkey")
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .with_columns(
            nation=col("n_name"),
            o_year=col("o_orderdate").dt.year(),
            amount=col("l_extendedprice") * (1 - col("l_discount"))
            - col("ps_supplycost") * col("l_quantity"),
        )
        .group_by("nation", "o_year")
        .agg(sum_profit=col("amount").sum())
        .sort("nation", "o_year", descending=[False, True])
    )


def q10(t):
    return (
        t["customer"]
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .filter(col("o_orderdate").is_between(date(1993, 10, 1), date(1994, 1, 1), "left"))
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .filter(col("l_returnflag") == "R")
        .join(t["nation"], left_on="c_nationkey", right_on="n_nationkey")
        .group_by(
            "c_custkey", "c_name", "c_acctbal", "c_phone", "n_name", "c_address", "c_comment"
        )
        .agg(revenue=(col("l_extendedprice") * (1 - col("l_discount"))).sum())
        .select(
            "c_custkey",
            "c_name",
            "revenue",
            "c_acctbal",
            "n_name",
            "c_address",
            "c_phone",
            "c_comment",
        )
        .sort("revenue", descending=True)
        .head(20)
    )


def q11(t):
    return (
        t["nation"]
        .filter(col("n_name") == "GERMANY")
        .join(t["supplier"], left_on="n_nationkey", right_on="s_nationkey")
        .join(t["partsupp"], left_on="s_suppkey", right_on="ps_suppkey")
        .group_by("ps_partkey")
        .agg(value=(col("ps_supplycost") * col("ps_availqty")).sum())
        .filter(col("value") > col("value").sum() * 0.0001)
        .sort("value", descending=True)
    )


def q12(t):
    return (
        t["lineitem"]
        .filter(
            col("l_shipmode").is_in(["MAIL", "SHIP"])
            & (col("l_commitdate") < col("l_receiptdate"))
            & (col("l_shipdate") < col("l_commitdate"))
            & col("l_receiptdate").is_between(date(1994, 1, 1), date(1995, 1, 1), "left")
        )
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .with_columns(
            high=pl.when(col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"]))
            .then(1)
            .otherwise(0),
            low=pl.when(~col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"]))
            .then(1)
            .otherwise(0),
        )
        .group_by("l_shipmode")
        .agg(high_line_count=col("high").sum(), low_line_count=col("low").sum())
        .sort("l_shipmode")
    )


def q13(t):
    return (
        t["customer"]
        .join(
            t["orders"].filter(~col("o_comment").str.contains("special.*requests")),
            left_on="c_custkey",
            right_on="o_custkey",
            how="left",
        )
        .group_by("c_custkey")
        .agg(c_count=col("o_orderkey").count())
        .group_by("c_count")
        .agg(custdist=pl.len())
        .sort("custdist", "c_count", descending=True)
    )


def q14(t):
    revenue = col("l_extendedprice") * (1 - col("l_discount"))
    return (
        t["lineitem"]
        .filter(col("l_shipdate").is_between(date(1995, 9, 1), date(1995, 10, 1), "left"))
        .join(t["part"], left_on="l_partkey", right_on="p_partkey")
        .select(
            promo_revenue=100.0
            * pl.when(col("p_type").str.starts_with("PROMO")).then(revenue).otherwise(0).sum()
            / revenue.sum()
        )
    )


def q15(t):
    revenue = (
        t["lineitem"]
        .filter(col("l_shipdate").is_between(date(1996, 1, 1), date(1996, 4, 1), "left"))
        .group_by("l_suppkey")
        .agg(total_revenue=(col("l_extendedprice") * (1 - col("l_discount"))).sum())
    )
    return (
        t["supplier"]
        .join(revenue, left_on="s_suppkey", right_on="l_suppkey")
        .filter(col("total_revenue") == col("total_revenue").max())
        .select("s_suppkey", "s_name", "s_address", "s_phone", "total_revenue")
        .sort("s_suppkey")
    )


def q16(t):
    return (
        t["part"]
        .filter(
            (col("p_brand") != "Brand#45")
            & ~col("p_type").str.starts_with("MEDIUM POLISHED")
            & col("p_size").is_in([49, 14, 23, 45, 19, 3, 36, 9])
        )
        .join(t["partsupp"], left_on="p_partkey", right_on="ps_partkey")
        .join(
            t["supplier"].filter(col("s_comment").str.contains("Customer.*Complaints")),
            left_on="ps_suppkey",
            right_on="s_suppkey",
            how="anti",
        )
        .group_by("p_brand", "p_type", "p_size")
        .agg(supplier_cnt=col("ps_suppkey").n_unique())
        .sort(
            "supplier_cnt",
            "p_brand",
            "p_type",
            "p_size",
            descending=[True, False, False, False],
        )
    )


def q17(t):
    quantities = t["lineitem"].group_by("l_partkey").agg(threshold=0.2 * col("l_quantity").mean())
    return (
        t["part"]
        .filter((col("p_brand") == "Brand#23") & (col("p_container") == "MED BOX"))
        .join(t["lineitem"], left_on="p_partkey", right_on="l_partkey")
        .join(quantities, left_on="p_partkey", right_on="l_partkey")
        .filter(col("l_quantity") < col("threshold"))
        .select(avg_yearly=col("l_extendedprice").sum() / 7.0)
    )


def q18(t):
    large_orders = (
        t["lineitem"]
        .group_by("l_orderkey")
        .agg(col("l_quantity").sum())
        .filter(col("l_quantity") > 300)
    )
    return (
        t["customer"]
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .join(large_orders, left_on="o_orderkey", right_on="l_orderkey", how="semi")
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .group_by("c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice")
        .agg(col("l_quantity").sum())
        .sort("o_totalprice", "o_orderdate", descending=[True, False])
        .head(100)
    )


def q19(t):
    return (
        t["lineitem"]
        .join(t["part"], left_on="l_partkey", right_on="p_partkey")
        .filter(
            (
                (col("p_brand") == "Brand#12")
                & col("p_container").is_in(["SM CASE", "SM BOX", "SM PACK", "SM PKG"])
                & col("l_quantity").is_between(1, 11)
                & col("p_size").is_between(1, 5)
                & col("l_shipmode").is_in(["AIR", "AIR REG"])
                & (col("l_shipinstruct") == "DELIVER IN PERSON")
            )
            | (
                (col("p_brand") == "Brand#23")
                & col("p_container").is_in(["MED BAG", "MED BOX", "MED PKG", "MED PACK"])
                & col("l_quantity").is_between(10, 20)
                & col("p_size").is_between(1, 10)
                & col("l_shipmode").is_in(["AIR", "AIR REG"])
                & (col("l_shipinstruct") == "DELIVER IN PERSON")
            )
            | (
                (col("p_brand") == "Brand#34")
                & col("p_container").is_in(["LG CASE", "LG BOX", "LG PACK", "LG PKG"])
                & col("l_quantity").is_between(20, 30)
                & col("p_size").is_between(1, 15)
                & col("l_shipmode").is_in(["AIR", "AIR REG"])
                & (col("l_shipinstruct") == "DELIVER IN PERSON")
            )
        )
        .select(revenue=(col("l_extendedprice") * (1 - col("l_discount"))).sum())
    )


def q20(t):
    quantities = (
        t["lineitem"]
        .filter(col("l_shipdate").is_between(date(1994, 1, 1), date(1995, 1, 1), "left"))
        .group_by("l_partkey", "l_suppkey")
        .agg(threshold=0.5 * col("l_quantity").sum())
    )
    parts = (
        t["partsupp"]
        .join(
            t["part"].filter(col("p_name").str.starts_with("forest")),
            left_on="ps_partkey",
            right_on="p_partkey",
            how="semi",
        )
        .join(
            quantities,
            left_on=["ps_partkey", "ps_suppkey"],
            right_on=["l_partkey", "l_suppkey"],
        )
        .filter(col("ps_availqty") > col("threshold"))
    )
    return (
        t["nation"]
        .filter(col("n_name") == "CANADA")
        .join(t["supplier"], left_on="n_nationkey", right_on="s_nationkey")
        .join(parts, left_on="s_suppkey", right_on="ps_suppkey", how="semi")
        .select("s_name", "s_address")
        .sort("s_name")
    )


def q21(t):
    late = t["lineitem"].filter(col("l_receiptdate") > col("l_commitdate"))
    multiple = (
        t["lineitem"]
        .group_by("l_orderkey")
        .agg(suppliers=col("l_suppkey").n_unique())
        .filter(col("suppliers") > 1)
    )
    multiple_late = (
        late.group_by("l_orderkey")
        .agg(suppliers=col("l_suppkey").n_unique())
        .filter(col("suppliers") > 1)
    )
    return (
        t["nation"]
        .filter(col("n_name") == "SAUDI ARABIA")
        .join(t["supplier"], left_on="n_nationkey", right_on="s_nationkey")
        .join(late, left_on="s_suppkey", right_on="l_suppkey")
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .filter(col("o_orderstatus") == "F")
        .join(multiple, on="l_orderkey", how="semi")
        .join(multiple_late, on="l_orderkey", how="anti")
        .group_by("s_name")
        .agg(numwait=pl.len())
        .sort("numwait", "s_name", descending=[True, False])
        .head(100)
    )


def q22(t):
    customers = (
        t["customer"]
        .with_columns(cntrycode=col("c_phone").str.slice(0, 2))
        .filter(col("cntrycode").is_in(["13", "31", "23", "29", "30", "18", "17"]))
    )
    return (
        customers.filter(col("c_acctbal") > col("c_acctbal").filter(col("c_acctbal") > 0).mean())
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey", how="anti")
        .group_by("cntrycode")
        .agg(numcust=pl.len(), totacctbal=col("c_acctbal").sum())
        .sort("cntrycode")
    )

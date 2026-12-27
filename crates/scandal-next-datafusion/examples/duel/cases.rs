//! The cases of docs/next/duel.md. SQL only says once what a host asks of one leaf: the leaf is taken out of the
//! physical plan and run by itself.
use std::path::PathBuf;

pub const OUT: &str = "/mnt/nvme/sn/bench/duel";
pub const TPCH: &str = "/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1";
const HITS: &str = "/mnt/nvme/clickbench_partitioned";

pub struct Case {
    pub name: &'static str,
    pub sql: &'static str,
    pub vortex: bool,
    pub leaf: Leaf,
    pub ordered: bool,
    pub delay_ns: u64,
    pub check: Check,
}

/// The table whose scan is the case.
#[derive(Clone, Copy)]
pub enum Leaf {
    Tpch(&'static str),
    Hits(usize),
    Made(&'static str),
}

#[derive(Clone, Copy, PartialEq)]
pub enum Check {
    /// The same rows, in any order.
    Rows,
    /// The first columns are keys, the others are added up.
    Sums(usize),
    /// The same smallest values of the last column.
    Top(usize),
    /// So many rows, whichever they are.
    Limit(usize),
}

const Q2: &str = "SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment FROM part, supplier, partsupp, nation, region WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND p_type LIKE '%BRASS' AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE' AND ps_supplycost = (SELECT MIN(ps_supplycost) FROM partsupp, supplier, nation, region WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE') ORDER BY s_acctbal DESC, n_name, s_name, p_partkey LIMIT 100";
const Q6: &str = "SELECT SUM(l_extendedprice * l_discount) FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24";
const Q8: &str = "SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share FROM (SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations GROUP BY o_year ORDER BY o_year";
const Q12: &str = "SELECT l_orderkey, l_shipmode FROM lineitem WHERE l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01'";
const SPARSE: &str = "SELECT l_orderkey, l_extendedprice, l_comment FROM lineitem WHERE l_partkey BETWEEN 100001 AND 100020";

pub fn cases() -> Vec<Case> {
    use Leaf::*;
    let case = |name: &'static str, leaf, sql, check| Case {
        name,
        sql,
        leaf,
        check,
        vortex: name.starts_with('V'),
        ordered: false,
        delay_ns: 0,
    };
    let lineitem = Tpch("lineitem");
    vec![
        case("V-T6", lineitem, Q6, Check::Sums(0)),
        case("V-T8", lineitem, Q8, Check::Rows),
        case("V-T2", Tpch("partsupp"), Q2, Check::Rows),
        case(
            "V-C2",
            Hits(100),
            "SELECT SUM(\"AdvEngineID\"), COUNT(*), AVG(\"ResolutionWidth\") FROM hits",
            Check::Sums(0),
        ),
        case(
            "V-T18",
            lineitem,
            "SELECT l_orderkey, SUM(l_quantity) FROM lineitem GROUP BY l_orderkey",
            Check::Sums(1),
        ),
        case(
            "P-T18",
            lineitem,
            "SELECT l_orderkey, SUM(l_quantity) FROM lineitem GROUP BY l_orderkey",
            Check::Sums(1),
        ),
        case("P-T12", lineitem, Q12, Check::Rows),
        case(
            "P-LIKE",
            Hits(20),
            "SELECT COUNT(*) FROM hits WHERE \"URL\" LIKE '%google%'",
            Check::Sums(0),
        ),
        case("P-hits", Hits(2), "SELECT * FROM hits", Check::Rows),
        Case {
            ordered: true,
            ..case("P-hits-ord", Hits(2), "SELECT * FROM hits", Check::Rows)
        },
        case("V-hits", Hits(2), "SELECT * FROM hits", Check::Rows),
        case(
            "P-top",
            Hits(20),
            "SELECT \"SearchPhrase\", \"EventTime\" FROM hits WHERE \"SearchPhrase\" <> '' ORDER BY \"EventTime\" LIMIT 10",
            Check::Top(10),
        ),
        case(
            "V-limit",
            Hits(20),
            "SELECT * FROM hits WHERE \"URL\" LIKE '%google%' LIMIT 10",
            Check::Limit(10),
        ),
        Case {
            delay_ns: 30_000_000,
            ..case("P-T6-30ms", lineitem, Q6, Check::Sums(0))
        },
        Case {
            delay_ns: 30_000_000,
            ..case("V-T6-30ms", lineitem, Q6, Check::Sums(0))
        },
        case("P-T6", lineitem, Q6, Check::Sums(0)),
        case("P-page", Made("page"), Q12, Check::Rows),
        case("P-group", Made("group"), Q12, Check::Rows),
        case("P-sparse", lineitem, SPARSE, Check::Rows),
        case("V-sparse", lineitem, SPARSE, Check::Rows),
    ]
}

impl Case {
    /// Each table that the query names, with its files.
    pub fn tables(&self) -> Vec<(&'static str, Vec<PathBuf>)> {
        let format = if self.vortex { "vortex" } else { "parquet" };
        match self.leaf {
            Leaf::Tpch(_) => [
                "lineitem", "orders", "customer", "part", "partsupp", "supplier", "nation",
                "region",
            ]
            .into_iter()
            .filter(|name| self.sql.contains(name))
            .map(|name| {
                (
                    name,
                    vec![format!("{TPCH}/{format}/{name}.{format}").into()],
                )
            })
            .collect(),
            Leaf::Hits(files) => {
                let dir = if self.vortex {
                    "vortex-file-compressed"
                } else {
                    "parquet"
                };
                vec![(
                    "hits",
                    (0..files)
                        .map(|i| format!("{HITS}/{dir}/hits_{i}.{format}").into())
                        .collect(),
                )]
            }
            Leaf::Made(name) => vec![(
                "lineitem",
                vec![format!("{OUT}/data/{name}.parquet").into()],
            )],
        }
    }

    pub fn table(&self) -> &'static str {
        match self.leaf {
            Leaf::Tpch(name) => name,
            Leaf::Hits(_) => "hits",
            Leaf::Made(_) => "lineitem",
        }
    }

    /// A column that only the wanted leaf has.
    pub fn column(&self) -> &'static str {
        match self.leaf {
            Leaf::Tpch("partsupp") => "ps_",
            Leaf::Tpch(_) | Leaf::Made(_) => "l_",
            Leaf::Hits(_) => "",
        }
    }
}

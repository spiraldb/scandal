#![cfg(test)]

use scandal_duckdb::{Database, ExtractedValue};
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS;
use std::sync::atomic::Ordering;
use tempfile::tempdir;
use vortex_error::VortexResult;

#[test]
fn positions() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for format in ["parquet", "vortex"] {
        let path = dir.path().join(format!("t.{format}"));
        let path = path.display();
        conn.query(&format!(
            "COPY (SELECT i AS x FROM range(8) t(i)) TO '{path}' (FORMAT {format})"
        ))?;
        assert!(
            conn.query(&format!("select addr from scandal_{format}('{path}')"))
                .is_err()
        );
        let table = format!("scandal_{format}('{path}', position='addr')");
        conn.query(&format!("select * from scandal_take_{format}('{path}',(select 0::ubigint x),position='x',union_by_name=true)"))?;
        let input =
            "(select i::ubigint addr,s from (values(6,0),(1,1),(6,2),(null,3),(8,4)) t(i,s))";
        let other = dir.path().join(format!("other.{format}"));
        let other = other.display();
        conn.query(&format!(
            "COPY (SELECT i+8 AS x FROM range(8) t(i)) TO '{other}' (FORMAT {format})"
        ))?;
        let files = format!("['{path}','{other}']");
        let stride = 1u64 << 40;
        for (sql, expected) in [
            (
                format!(
                    "select x from scandal_{format}({files},position='p') where p in (1,{},99) order by x",
                    stride + 2
                ),
                vec![1, 10],
            ),
            (
                format!(
                    "select x from scandal_take_{format}({files}, (select ({}+2)::ubigint p),position='p')",
                    stride
                ),
                vec![10],
            ),
            (
                format!("select count(*) from {table} where addr=3"),
                vec![1],
            ),
            (
                format!(
                    "select count(*) from scandal_take_{format}('{path}', (select (i%9)::ubigint addr from range(4500) t(i)),position='addr')"
                ),
                vec![4000],
            ),
            (
                format!("select x from {table} where addr in (1,1,6,9) order by x"),
                vec![1, 6],
            ),
            (
                format!("select addr::bigint from {table} where x=6"),
                vec![6],
            ),
            (format!("select x from {table} where addr=3"), vec![3]),
            (
                format!("select x from {table} where addr!=3 order by x"),
                vec![0, 1, 2, 4, 5, 6, 7],
            ),
            (
                format!(
                    "select s::bigint from scandal_take_{format}('{path}',{input},position='addr') order by s"
                ),
                vec![0, 1, 2],
            ),
            (
                format!(
                    "select x*10+s from scandal_take_{format}('{path}',{input},position='addr') order by s"
                ),
                vec![60, 11, 62],
            ),
        ] {
            let count = &NATIVE_IO_STATS.scan_rows;
            let before = count.load(Ordering::Relaxed);
            let mut got = vec![];
            for chunk in conn.query(&sql)? {
                for i in 0..chunk.len() {
                    let ExtractedValue::BigInt(value) = chunk
                        .get_vector(0)
                        .get_value(i, chunk.len())
                        .unwrap()
                        .extract()
                    else {
                        panic!("expected BIGINT")
                    };
                    got.push(value);
                }
            }
            assert_eq!(got, expected, "{sql}");
            if sql.ends_with("where addr=3") && sql.starts_with("select x ") {
                assert_eq!(count.load(Ordering::Relaxed) - before, 1);
            }
        }
    }
    // Persist the address scope, then reverse otherwise unchanged files.
    std::thread::sleep(std::time::Duration::from_secs(1));
    let a = dir.path().join("t.parquet");
    let b = dir.path().join("other.parquet");
    let (a, b) = (a.display(), b.display());
    let mut token = String::new();
    for chunk in conn.query(&format!(
        "select revision from scandal_revision_parquet(['{a}','{b}'],union_by_name=true)"
    ))? {
        let ExtractedValue::Varchar(value) = chunk
            .get_vector(0)
            .get_value(0, chunk.len())
            .unwrap()
            .extract()
        else {
            panic!("expected revision")
        };
        token = value.as_str().to_owned();
    }
    assert!(!token.is_empty());
    conn.query(&format!(
        "select p from scandal_parquet(['{a}','{b}'],position='p',revision='{token}')"
    ))?;
    let err=conn.query(&format!("select x from scandal_take_parquet(['{b}','{a}'],(select 1::ubigint p),position='p',revision='{token}')")).unwrap_err();
    assert!(err.to_string().contains("Stale position revision"), "{err}");
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address"
    );
    let sql = format!(
        "select x from scandal_take_iceberg('{path}',(select i::ubigint addr from range(10) t(i)),position='addr')"
    );
    let mut count = 0;
    for chunk in conn.query(&sql)? {
        count += chunk.len();
    }
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn parallel_tickets_keep_their_inputs() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    conn.query("SET preserve_insertion_order=false")?;
    let path = dir.path().join("parallel.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT i AS x FROM range(32768) t(i)) TO '{path}'"
    ))?;
    conn.query("CREATE TABLE keys AS SELECT i, (i%32769)::UBIGINT AS p FROM range(600000) t(i)")?;
    let sql = format!(
        "SELECT count(*) FROM scandal_take_parquet('{path}', (SELECT * FROM keys), position='p') WHERE x=i%32769"
    );
    for chunk in conn.query(&sql)? {
        let count = chunk
            .get_vector(0)
            .get_value(0, chunk.len())
            .unwrap()
            .extract();
        assert!(matches!(count, ExtractedValue::BigInt(599982)), "{count:?}");
    }
    Ok(())
}

#[test]
fn ordered_take_keeps_each_input_batch_index() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    conn.query("SET preserve_insertion_order=true")?;
    let path = dir.path().join("ordered.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT i AS x FROM range(32768) t(i)) TO '{path}'"
    ))?;
    let keys = dir.path().join("input.parquet");
    let keys = keys.display();
    conn.query(&format!("COPY (SELECT i, (i%32768)::UBIGINT AS p FROM range(600000) t(i)) TO '{keys}' (ROW_GROUP_SIZE 8192)"))?;
    conn.query(&format!("CREATE TABLE out_rows AS SELECT i,x FROM scandal_take_parquet('{path}', (SELECT * FROM scandal_parquet('{keys}')), position='p')"))?;
    for chunk in conn.query("SELECT count(*) FROM out_rows WHERE i=rowid AND x=i%32768")? {
        let count = chunk
            .get_vector(0)
            .get_value(0, chunk.len())
            .unwrap()
            .extract();
        assert!(matches!(count, ExtractedValue::BigInt(600000)), "{count:?}");
    }
    Ok(())
}

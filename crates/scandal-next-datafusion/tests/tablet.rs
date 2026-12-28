#![cfg(test)]
//! The distribution does not depend on the tablet reader.
#[path = "../../scandal-next-tablet/tests/fixture/mod.rs"]
mod fixture;

use datafusion::arrow::array::Int64Array;
use datafusion::prelude::SessionContext;
use fixture::{Row, write};
use scandal_next_datafusion::{NextTable, defaults, register_table_functions_with};
use scandal_next_tablet::FORMAT;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_tablet_reader() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    for id in [1, 4] {
        let rows = (id..id + 3)
            .map(|id| Row {
                id,
                city: None,
                price: 1.,
                tags: vec![],
            })
            .collect();
        std::fs::write(
            dir.path().join(format!("{id}.tablet")),
            write(&[rows], &[(id == 1).then_some(vec![false, true, false])]),
        )?;
    }
    let ctx = SessionContext::new();
    let formats = defaults().with(FORMAT)?;
    register_table_functions_with(&ctx, formats.clone())?;
    let path = dir.path().to_string_lossy();
    let bad = defaults().with(FORMAT.dense())?;
    let result = NextTable::open_in_with_formats(&ctx.state(), [&path], bad).await;
    assert!(matches!(result, Err(e) if e.to_string().contains("promised dense")));
    std::fs::write(dir.path().join("_SUCCESS"), [])?;
    std::fs::write(dir.path().join(".hidden"), [])?;
    NextTable::open_in_with_formats(&ctx.state(), [&path], formats).await?;
    // A supported file must never hide a second, unsupported file.
    std::fs::write(dir.path().join("other.data"), [])?;
    let result = ctx
        .sql(&format!("select * from next_tablet('{path}')"))
        .await;
    let Err(error) = result else {
        panic!("directory bind ignored other.data");
    };
    assert!(error.to_string().contains("other.data"), "{error}");
    let sql = format!(
        "select sum(id) from next_tablet('{}/*.tablet') where id > 2",
        dir.path().display()
    );
    let result = ctx.sql(&sql).await?.collect().await?;
    assert_eq!(
        result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(0)),
        Some(18)
    );
    Ok(())
}

#[test]
fn conflicting_readers_fail_before_registration() {
    let mut reader = FORMAT;
    reader.name = "PARQUET";
    assert!(defaults().with(reader).is_err());
    reader.name = "tablet";
    for extensions in [&["tablet", "IpC"], &["tablet", ".bad"], &["table\0t", "x"]] {
        reader.extensions = extensions;
        assert!(defaults().with(reader).is_err());
    }
}

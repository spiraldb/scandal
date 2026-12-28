#![cfg(test)]
//! The distribution does not depend on the tablet reader.
#[path = "../../scandal-next-tablet/tests/fixture/mod.rs"]
mod fixture;

use datafusion::arrow::array::Int64Array;
use datafusion::prelude::SessionContext;
use fixture::{Row, write};
use scandal_next_datafusion::register_table_functions;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn linked_tablet_reader() -> datafusion::common::Result<()> {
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
            write(&[rows], &[None]),
        )?;
    }
    let ctx = SessionContext::new();
    register_table_functions(&ctx)?;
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

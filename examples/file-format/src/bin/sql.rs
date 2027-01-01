use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use scandal::format::{FileFormat, Formats};
use scandal::plan::{Cell, Plan, Span};
use scandal_datafusion::{register_rules, register_table_functions_with};
use tutorial_file_format::Layout;
use vortex_session::VortexSession;

#[derive(Debug, Clone, Copy)]
struct Tiny;

impl FileFormat for Tiny {
    fn name(&self) -> &str {
        "tiny"
    }
    fn extensions(&self) -> &[&str] {
        &["tiny"]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        Layout::Paged.open_file(tail, session)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("orders.tiny");
    std::fs::write(&path, Layout::Paged.sample()?)?;

    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    let formats = Formats::new().file(Tiny);
    register_table_functions_with(&ctx, formats)?;

    let sql = format!(
        "SELECT id, status FROM scandal_tiny('{}') WHERE status = 'refunded'",
        path.display().to_string().replace('\'', "''")
    );
    let batches = ctx.sql(&sql).await?.collect().await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let row = batches.iter().find(|b| b.num_rows() > 0).ok_or("no rows")?;
    assert_eq!(
        ScalarValue::try_from_array(row.column(0), 0)?,
        ScalarValue::Int64(Some(40_500))
    );
    assert_eq!(
        ScalarValue::try_from_array(row.column(1), 0)?.to_string(),
        "refunded"
    );
    println!("{}", pretty_format_batches(&batches)?);
    Ok(())
}

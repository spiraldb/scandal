use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;
use scandal::format::{FileFormat, Formats};
use scandal::plan::{Cell, Plan, Span};
use scandal_datafusion::register_table_functions_with;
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

    let ctx = SessionContext::new();
    let formats = Formats::new().file(Tiny);
    register_table_functions_with(&ctx, formats)?;

    let sql = format!(
        "SELECT id, status FROM scandal_tiny('{}') WHERE status = 'refunded'",
        path.display().to_string().replace('\'', "''")
    );
    let batches = ctx.sql(&sql).await?.collect().await?;
    let table = pretty_format_batches(&batches)?.to_string();
    assert_eq!(table.lines().nth(3), Some("| 40500 | refunded |"));
    assert_eq!(table.lines().count(), 5);
    println!("{table}");
    Ok(())
}

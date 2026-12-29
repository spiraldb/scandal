//! A table selection in a checkpointed file.
use scandal_next::format::{Argument, FileFormat, Lookup, OptionSpec, Options};
use scandal_next::plan::{Cell, Plan, Span};
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{ensure_checkpointed, open, wal_paths};

#[derive(Debug)]
pub struct DuckDb;
#[derive(Debug)]
struct Selected(String);

impl FileFormat for DuckDb {
    fn name(&self) -> &str {
        "duckdb"
    }
    fn extensions(&self) -> &[&str] {
        &["duckdb"]
    }
    fn options(&self) -> &[OptionSpec] {
        &[OptionSpec {
            name: "table",
            kind: Argument::String,
            required: true,
        }]
    }
    fn trailer(&self) -> bool {
        false
    }
    fn bind(&self, options: &Options) -> VortexResult<Option<Arc<dyn FileFormat>>> {
        let name = options
            .get("table")
            .ok_or_else(|| vortex_err!("missing table"))?;
        Ok(Some(Arc::new(Selected(name.clone()))))
    }
    fn open(&self, _: Span, _: &VortexSession) -> Cell<Arc<Plan>> {
        Cell::read(Vec::<Span>::new(), |_| Err(vortex_err!("missing table")))
    }
}
impl FileFormat for Selected {
    fn name(&self) -> &str {
        DuckDb.name()
    }
    fn extensions(&self) -> &[&str] {
        DuckDb.extensions()
    }
    fn trailer(&self) -> bool {
        false
    }
    fn check(&self, at: &str) -> VortexResult<Lookup<()>> {
        let logs = wal_paths(at);
        Ok(Lookup::sizes(logs.to_vec(), move |sizes| {
            vortex_ensure!(sizes.len() == logs.len(), "missing log size");
            for (log, size) in logs.iter().zip(sizes) {
                ensure_checkpointed(log, size.unwrap_or_default())?;
            }
            Ok(Lookup::Ready(()))
        }))
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        open(tail.object, &self.0, session)
    }
}

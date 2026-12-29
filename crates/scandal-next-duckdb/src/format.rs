//! A catalog selection is valid only for a checkpointed file.
use std::sync::Arc;

use scandal_next::format::{
    Argument, Cardinality, Formats, Lookup, OptionSpec, Options, Table, TableFormat,
};
use scandal_next::plan::{Cell, Plan};
use scandal_next::scan::LinkEstimate;
use vortex_array::{dtype::DType, expr::BoundExpression};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{ensure_checkpointed, open, wal_paths};

#[derive(Debug)]
pub struct DuckDb;

fn checked<T: 'static>(
    at: &str,
    object: u32,
    options: &Options,
    session: &VortexSession,
    then: impl FnOnce(Cell<Arc<Plan>>) -> Lookup<T> + Send + 'static,
) -> VortexResult<Lookup<T>> {
    let table = options
        .get("table")
        .ok_or_else(|| vortex_err!("expected table"))?
        .clone();
    vortex_ensure!(options.len() == 1, "expected only table");
    let session = session.clone();
    let logs = wal_paths(at);
    Ok(Lookup::sizes(logs.to_vec(), move |sizes| {
        vortex_ensure!(sizes.len() == logs.len(), "missing log size");
        for (log, size) in logs.iter().zip(sizes) {
            ensure_checkpointed(log, size.unwrap_or_default())?;
        }
        Ok(then(open(object, &table, &session)))
    }))
}

impl TableFormat for DuckDb {
    fn name(&self) -> &str {
        "duckdb"
    }
    fn options(&self) -> &[OptionSpec] {
        &[OptionSpec {
            name: "table",
            kind: Argument::String,
            required: true,
        }]
    }
    fn replayable(&self) -> bool {
        true
    }
    fn file_extension(&self) -> Option<&str> {
        Some("duckdb")
    }
    fn open_file(
        &self,
        at: &str,
        object: u32,
        options: &Options,
        session: &VortexSession,
    ) -> VortexResult<Lookup<Cell<Arc<Plan>>>> {
        checked(at, object, options, session, Lookup::Ready)
    }
    fn open(
        &self,
        at: &str,
        options: &Options,
        _formats: &Formats,
        session: &VortexSession,
        _link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>> {
        let path = at.to_owned();
        let ctx = session.clone();
        checked(at, 0, options, session, move |cell| {
            Lookup::read(vec![path], cell, move |plan| {
                Ok(Lookup::Ready(
                    Arc::new(Bound(Arc::clone(plan.as_ref()), plan.cardinality(&ctx)))
                        as Arc<dyn Table>,
                ))
            })
        })
    }
}

struct Bound(Arc<Plan>, Option<Cardinality>);
impl Table for Bound {
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn count(&self) -> Option<Cardinality> {
        self.1
    }
    fn plan(&self, _filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>> {
        Ok(Lookup::Ready(Arc::clone(&self.0)))
    }
}

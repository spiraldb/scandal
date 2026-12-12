//! [`ScandalTable`]: the one plan a provider holds for its table.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::plan::{AggRequest, LazyNode, Plan};

use super::builder::vx_scalar_u64;

/// A table as one declarative [`Plan`], usually a [`scandal::format::Directory`] of its files'
/// nodes: each file a node its format opened, or one that opens it when a scan reaches it.
///
/// Every question a rule asks of the table (rows, zones, membership indexes) is asked of this
/// plan; the provider keeps no per-file state beside it. The files' order is the order of the
/// storage's objects, which only registration maps to the host's I/O driver.
#[derive(Clone, Debug)]
pub struct ScandalTable {
    plan: Arc<Plan>,
    formats: Arc<str>,
    may_have_deletes: bool,
}

impl ScandalTable {
    /// The table `plan`, whose rows some file may delete unless every file's node knows its
    /// live rows exactly and they are all it addresses.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        let may_have_deletes = plan
            .table_files()
            .iter()
            .any(|file| file.live_row_count() != Some(file.row_count()));
        Self {
            plan,
            formats: Arc::from("scandal"),
            may_have_deletes,
        }
    }

    /// The table of the single node `node`.
    #[must_use]
    pub fn from_node(node: Arc<dyn LazyNode>) -> Self {
        Self::new(Arc::new(Plan::Lazy(node)))
    }

    /// Names the table's formats as plans print them (`"parquet+vortex"`).
    #[must_use]
    pub fn with_formats(mut self, formats: impl Into<Arc<str>>) -> Self {
        self.formats = formats.into();
        self
    }

    /// Declares whether some file may hold rows its plans delete, as registration learned it.
    #[must_use]
    pub const fn with_deletes(mut self, may_have_deletes: bool) -> Self {
        self.may_have_deletes = may_have_deletes;
        self
    }

    /// The table's plan.
    #[must_use]
    pub const fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    /// The table's files, one per object of its storage, in scan order.
    #[must_use]
    pub fn files(&self) -> &[Arc<Plan>] {
        self.plan.table_files()
    }

    /// Each file's node, or an error naming the first file that is not one.
    pub(crate) fn file_nodes(&self) -> DFResult<Vec<Arc<dyn LazyNode>>> {
        self.files()
            .iter()
            .enumerate()
            .map(|(idx, file)| match file.as_ref() {
                Plan::Lazy(node) => Ok(Arc::clone(node)),
                _ => Err(DataFusionError::Internal(format!(
                    "file {idx} of the table is not a plan node"
                ))),
            })
            .collect()
    }

    /// The distinct names of the table's formats, joined by `+`.
    #[must_use]
    pub fn format_names(&self) -> &str {
        &self.formats
    }

    /// Whether some file may hold rows its plans delete, so its metadata (row counts, zone
    /// statistics) may describe rows a scan never returns.
    #[must_use]
    pub const fn may_have_deletes(&self) -> bool {
        self.may_have_deletes
    }
}

/// A table plan's files.
pub(crate) trait TableFiles {
    /// The files of a table plan: a concatenation's children, nothing for an empty plan, or
    /// else the plan itself.
    fn table_files(self: &Arc<Self>) -> &[Arc<Plan>];
}

impl TableFiles for Plan {
    fn table_files(self: &Arc<Self>) -> &[Arc<Plan>] {
        match self.as_ref() {
            Self::Concat { children, .. } => children,
            Self::Empty { .. } => &[],
            _ => std::slice::from_ref(self),
        }
    }
}

/// Row counts of a plan beyond the rows it addresses.
pub(crate) trait LiveRows {
    /// The live rows, when the plan's metadata knows them exactly.
    fn live_row_count(&self) -> Option<u64>;
}

impl LiveRows for dyn LazyNode {
    fn live_row_count(&self) -> Option<u64> {
        self.summarize(&AggRequest::row_count())
            .as_ref()
            .and_then(vx_scalar_u64)
    }
}

impl LiveRows for Plan {
    fn live_row_count(&self) -> Option<u64> {
        self.summarize(&AggRequest::row_count())
            .as_ref()
            .and_then(vx_scalar_u64)
    }
}

/// The distinct names of `formats`, in order, joined by `+`.
pub(crate) fn join_format_names<'a>(formats: impl IntoIterator<Item = &'a str>) -> String {
    let mut names: Vec<&str> = Vec::new();
    for name in formats {
        if !names.contains(&name) {
            names.push(name);
        }
    }
    names.join("+")
}

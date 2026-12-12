//! [`ScandalTable`]: the one plan a provider holds for its table.

use std::sync::Arc;

use scandal::plan::{AggRequest, LazyNode, Plan};

use super::builder::vx_scalar_u64;

/// A table as one declarative [`Plan`], usually a [`scandal::format::Directory`] of its files'
/// nodes: each file a node its format opened, or one that opens it when a scan reaches it.
///
/// Every question a rule asks of the table (rows, zones, membership indexes) is asked of this
/// plan, and every feature that addresses its rows (row addresses, sorted runs, bloom sidecars)
/// works in its row domain, through the parts it expands into
/// ([`scandal::plan::LazyNode::expand_parts`]): the provider never looks inside it for files.
#[derive(Clone, Debug)]
pub struct ScandalTable {
    plan: Arc<Plan>,
    formats: Arc<str>,
    may_have_deletes: bool,
    /// Only the provider's unopened directory can guarantee a type check at every open.
    pub(super) exact_lazy_schema: bool,
}

impl ScandalTable {
    /// The table `plan`, whose rows some file may delete unless its nodes know its live rows
    /// exactly and they are all it addresses.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        let may_have_deletes = plan.live_row_count() != Some(plan.row_count());
        Self {
            plan,
            formats: Arc::from("scandal"),
            may_have_deletes,
            exact_lazy_schema: false,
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

    pub(crate) const fn has_exact_lazy_schema(&self) -> bool {
        self.exact_lazy_schema
    }

    /// The table's plan.
    #[must_use]
    pub const fn plan(&self) -> &Arc<Plan> {
        &self.plan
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

//! [`ScandalTable`]: the one plan a provider holds for its table.

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::DirectorySnapshot;
use scandal::plan::{AggRequest, LazyNode, Plan};
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use super::vortex_to_df_err;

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
    root: TableRoot,
    formats: Arc<str>,
    may_have_deletes: bool,
}

/// Object binding policy is independent of the declared table schema.
#[derive(Clone, Debug)]
enum TableRoot {
    /// A compatibility plan can address pre-registered objects directly.
    Prebound(Arc<Plan>),
    /// Each operation binds its descriptors through the active I/O context.
    Metadata(Arc<Plan>),
    Directory(DirectorySnapshot),
}

impl ScandalTable {
    /// The table `plan`, whose rows some file may delete unless its nodes know its live rows
    /// exactly and they are all it addresses. This constructor registers the
    /// entire storage snapshot before planning to support embedded object IDs.
    /// Embedded numeric IDs must already belong to this scheduler.
    /// Prefer [`Self::from_snapshot`] for lazy catalogs or [`Self::from_metadata`]
    /// when every operation binds its descriptors via [`scandal::plan::IoCx::bind_object`].
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        let may_have_deletes = plan.may_have_deletes(plan.live_row_count());
        Self {
            root: TableRoot::Prebound(plan),
            formats: Arc::from("scandal"),
            may_have_deletes,
        }
    }

    /// A host-independent plan. Bind each object through the current I/O
    /// context before reading, including when metadata is already cached.
    #[must_use]
    pub fn from_metadata(plan: Arc<Plan>) -> Self {
        let may_have_deletes = plan.may_have_deletes(plan.live_row_count());
        Self {
            root: TableRoot::Metadata(plan),
            formats: Arc::from("scandal"),
            may_have_deletes,
        }
    }

    pub(crate) const fn requires_prebinding(&self) -> bool {
        matches!(self.root, TableRoot::Prebound(_))
    }

    /// The table of the single node `node`.
    #[must_use]
    pub fn from_node(node: Arc<dyn LazyNode>) -> Self {
        Self::new(Arc::new(Plan::Lazy(node)))
    }

    /// All engine ordinals, including those used to consult metadata before
    /// execution, refer to the root's declared type.
    pub(crate) fn validate_schema(&self, session: &VortexSession, schema: &Schema) -> DFResult<()> {
        let declared = session
            .arrow()
            .from_arrow_schema(schema)
            .map_err(vortex_to_df_err)?;
        if self.plan().dtype() != &declared {
            return Err(DataFusionError::Plan(format!(
                "scan input exposes {}, expected {declared}",
                self.plan().dtype()
            )));
        }
        Ok(())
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

    /// A homogeneous snapshot, including a catalog of unopened files.
    /// Supply storage descriptors from [`super::ScandalStorage::object_specs`].
    #[must_use]
    pub fn from_snapshot(snapshot: DirectorySnapshot) -> Self {
        Self {
            root: TableRoot::Directory(snapshot),
            formats: Arc::from("scandal"),
            may_have_deletes: false,
        }
    }

    /// The table's plan.
    #[must_use]
    pub const fn plan(&self) -> &Arc<Plan> {
        match &self.root {
            TableRoot::Directory(snapshot) => snapshot.root(),
            TableRoot::Prebound(plan) | TableRoot::Metadata(plan) => plan,
        }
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
    fn exact_physical_rows(&self) -> Option<u64>;

    /// Absence of deletes needs two exact counts. An equal estimate is insufficient.
    fn may_have_deletes(&self, live: Option<u64>) -> bool {
        !matches!(live.zip(self.exact_physical_rows()), Some((a, b)) if a == b)
    }
}

impl LiveRows for dyn LazyNode {
    fn exact_physical_rows(&self) -> Option<u64> {
        self.has_exact_physical_rows()
            .then(|| self.estimated_physical_rows())
    }

    fn live_row_count(&self) -> Option<u64> {
        self.exact_summary(&AggRequest::row_count())
            .as_ref()
            .and_then(vx_scalar_u64)
    }
}

impl LiveRows for Plan {
    fn exact_physical_rows(&self) -> Option<u64> {
        self.row_domain().exact_rows()
    }

    fn live_row_count(&self) -> Option<u64> {
        self.exact_summary(&AggRequest::row_count())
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

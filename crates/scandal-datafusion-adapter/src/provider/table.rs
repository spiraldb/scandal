//! [`ScandalTable`]: the one plan a provider holds for its table.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::Schema;
use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::DirectorySnapshot;
use scandal::plan::{AggRequest, LazyNode, Plan};
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use super::{TableIo, vortex_to_df_err};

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
    execution: Execution,
    formats: Arc<str>,
    may_have_deletes: bool,
}

/// Establish the lifetime contract once, before either a provider or a
/// physical execution plan can accept this table.
#[derive(Clone, Debug)]
enum Execution {
    Direct { started: Arc<AtomicBool> },
    Reusable,
}

impl ScandalTable {
    /// A single execution of an arbitrary physical root. All clones share
    /// the claim. Embedded numeric object IDs must belong to this runtime.
    /// Use [`Self::from_metadata`] to register restartable descriptors.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        Self::with_execution(
            plan,
            Execution::Direct {
                started: Arc::default(),
            },
        )
    }

    /// Validate a host-independent root before sharing it across executions.
    /// Each operation must bind its objects through the current I/O context.
    pub fn from_metadata(plan: Arc<Plan>) -> DFResult<Self> {
        plan.require_restartable().map_err(vortex_to_df_err)?;
        Ok(Self::with_execution(plan, Execution::Reusable))
    }

    fn with_execution(plan: Arc<Plan>, execution: Execution) -> Self {
        let may_have_deletes = plan.may_have_deletes(plan.live_row_count());
        Self {
            plan,
            execution,
            formats: Arc::from("scandal"),
            may_have_deletes,
        }
    }

    pub(crate) const fn is_reusable(&self) -> bool {
        matches!(self.execution, Execution::Reusable)
    }

    /// Claim at execution, after optimization. DataFusion partitions share
    /// one scan, so only its initializer reaches this point. A direct plan
    /// can address pre-registered objects through embedded numeric IDs.
    pub(crate) fn bind_for_execution(&self, io: &TableIo) -> DFResult<()> {
        if let Execution::Direct { started } = &self.execution {
            if started.swap(true, Ordering::AcqRel) {
                return Err(DataFusionError::Execution(
                    "direct plan already started, supply a fresh root or register reusable metadata".into(),
                ));
            }
            io.bind_all()?;
        }
        Ok(())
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
            // Directory construction already validated the root. Do not
            // walk a lazy catalog to infer statistics at registration.
            plan: Arc::clone(snapshot.root()),
            execution: Execution::Reusable,
            formats: Arc::from("scandal"),
            may_have_deletes: false,
        }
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
    fn exact_physical_rows(&self) -> Option<u64>;

    /// Absence of deletes needs two exact counts. An equal estimate is insufficient.
    fn may_have_deletes(&self, live: Option<u64>) -> bool {
        !matches!(live.zip(self.exact_physical_rows()), Some((a, b)) if a == b)
    }
}

impl LiveRows for dyn LazyNode {
    fn exact_physical_rows(&self) -> Option<u64> {
        self.row_domain().exact_rows()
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
pub fn join_format_names<'a>(formats: impl IntoIterator<Item = &'a str>) -> String {
    let mut names: Vec<&str> = Vec::new();
    for name in formats {
        if !names.contains(&name) {
            names.push(name);
        }
    }
    names.join("+")
}

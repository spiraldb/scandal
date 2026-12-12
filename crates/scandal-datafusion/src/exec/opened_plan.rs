//! Binding a DataFusion physical input to its shared execution.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use scandal::format::ScanRequest;
use scandal::plan::{ColMask, Plan};
use scandal::scan::{OrderMode, Scan, ScanBuilder};

use super::ScandalExec;
use crate::provider::{ScandalTable, TableIo};

impl TableIo {
    /// Custom roots can embed object IDs and need
    /// the entire registry in place before planning begins.
    pub(crate) fn bind_custom_plan(&self, table: &ScandalTable) -> DFResult<()> {
        if table.requires_prebinding() {
            self.bind_all()?;
        }
        Ok(())
    }
}

/// A directory keeps the original table domain until a worker opens a file.
/// A direct input has already been expanded for this execution.
pub(super) enum ScanInput {
    Directory {
        root: Arc<Plan>,
        footer_budget: usize,
    },
    Direct(Arc<Plan>),
}

impl ScanInput {
    pub(super) fn root(&self) -> &Arc<Plan> {
        match self {
            Self::Directory { root, .. } | Self::Direct(root) => root,
        }
    }
}

/// A query and its physical input, plus the host resources used to execute it.
pub(crate) struct OpenedPlan {
    pub(super) input: ScanInput,
    /// The table-bound query and its execution-specific hints and counters.
    pub(crate) request: Arc<ScanRequest>,
    /// The columns the plan opened.
    pub(crate) open_cols: ColMask,
    pub(crate) io: TableIo,
}

impl OpenedPlan {
    #[cfg(test)]
    pub(crate) async fn expanded_parts(&self) -> DFResult<Vec<Arc<Plan>>> {
        super::FilePlanner::new(Arc::clone(&self.request), 1)
            .plan(self.input.root(), &self.io)
            .await
    }

    pub(crate) fn scan_builder(
        &self,
        source: &ScandalExec,
        order: OrderMode,
    ) -> DFResult<ScanBuilder> {
        let scheduler = Arc::clone(self.io.scheduler());
        let request = Arc::clone(&self.request);
        let mut builder =
            Scan::builder_with_scheduler(Arc::clone(self.input.root()), request, scheduler, order)
                .with_object_binding(self.io.binding())
                .with_session(source.vortex_session().clone());
        if let ScanInput::Directory { footer_budget, .. } = self.input {
            // Late workers borrow idle slots from the same scan-wide grant.
            builder = builder.map_options(|options| {
                options
                    .with_max_concurrent_lazy_scouts(footer_budget)
                    .with_max_scan_lazy_scouts(footer_budget)
            });
        }
        if let Some(kv) = source.kv_cache() {
            builder = builder.with_kv_cache(Arc::clone(kv));
        }
        Ok(builder)
    }
}

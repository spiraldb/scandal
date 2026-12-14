//! Binding a DataFusion physical input to its shared execution.

use datafusion::common::Result as DFResult;
use scandal::operator::scan::ScanBuilder;

use crate::provider::{ScandalTable, TableIo};
#[cfg(test)]
use crate::provider::{drive_with_pump, vortex_to_df_err};
#[cfg(test)]
use scandal::format::ExpansionRequest;
#[cfg(test)]
use scandal::plan::{NodeIo, Plan};
#[cfg(test)]
use std::sync::Arc;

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

/// One validated root and its host resources. All output modes consume
/// this builder. Discovery starts with the first worker.
pub(crate) struct OpenedPlan {
    pub(crate) builder: ScanBuilder,
    pub(crate) io: TableIo,
    #[cfg(test)]
    pub(super) root: Arc<Plan>,
    #[cfg(test)]
    pub(super) request: ExpansionRequest,
}

#[cfg(test)]
impl OpenedPlan {
    pub(crate) async fn expanded_parts(&self) -> DFResult<Vec<Arc<Plan>>> {
        let scope = self.io.scope();
        let mut session = scope.session();
        let mut cx = NodeIo::new(&scope, &mut session);
        drive_with_pump(
            self.root.expand_file_plans(&self.request, &mut cx, 1),
            &self.io.pump,
        )
        .await
        .map_err(vortex_to_df_err)
    }
}

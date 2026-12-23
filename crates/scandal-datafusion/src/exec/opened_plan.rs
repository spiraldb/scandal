//! Binding a DataFusion physical input to its shared execution.

#[cfg(test)]
use datafusion::common::Result as DFResult;
use scandal::operator::scan::ScanBuilder;

use crate::provider::TableIo;
#[cfg(test)]
use crate::provider::vortex_to_df_err;
#[cfg(test)]
use scandal::format::ExpansionRequest;
#[cfg(test)]
use scandal::plan::{IoContext, Plan};
#[cfg(test)]
use std::sync::Arc;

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
        let mut cx = IoContext::new(&scope, &mut session);
        self.io
            .pump
            .drive_open(self.root.expand_file_plans(&self.request, &mut cx, 1))
            .await
            .map_err(vortex_to_df_err)
    }
}

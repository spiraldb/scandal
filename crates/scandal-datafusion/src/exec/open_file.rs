//! Open a scan's files, retaining their physical types for query binding.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::{PlanPart, ScanRequest};
use scandal::plan::{IoCx, Plan};

use crate::provider::{TableIo, drive_with_pump, vortex_to_df_err};
use crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index;
use crate::rules::topk_probe::wrap_plan_with_row_address;
use crate::rules::{RuntimeBloomAttachment, VortexZoneBloomIndex};

/// Plans one scan's table from one [`ScanRequest`]: the table's nodes decide its plan,
/// crediting what they pruned to the request's [`PrunedZones`]; this adds only what the engine
/// layers on top of each part's plan, by the part's rows.
pub(super) struct FilePlanner {
    request: Arc<ScanRequest>,
    /// How many of the table's files expand at once.
    concurrency: usize,
    runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
    bloom_index: Option<Arc<VortexZoneBloomIndex>>,
}

impl FilePlanner {
    pub(super) const fn new(request: Arc<ScanRequest>, concurrency: usize) -> Self {
        Self {
            request,
            concurrency,
            runtime_bloom: None,
            bloom_index: None,
        }
    }

    /// Wraps each file's plan with the table's zone bloom `index` for the file, counting its
    /// probes on `runtime_bloom`.
    pub(super) fn with_blooms(
        mut self,
        runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
        index: Option<Arc<VortexZoneBloomIndex>>,
    ) -> Self {
        self.runtime_bloom = runtime_bloom;
        self.bloom_index = index;
        self
    }

    /// Preserve explicit parts on known layouts, including multi-file nodes.
    pub(super) async fn plan(&self, table: &Arc<Plan>, io: &TableIo) -> DFResult<Vec<Arc<Plan>>> {
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoCx::new(&scope, &mut session);
        if !self.request.needs.row_address
            && self.bloom_index.is_none()
            && !table.has_exact_row_count()
        {
            // An estimated file may only know its surviving rows after pruning.
            // Keep the files separate for per-type aggregate and query binding.
            return drive_with_pump(
                table.expand_file_plans(&self.request, &mut cx, self.concurrency),
                &io.pump,
            )
            .await
            .map_err(vortex_to_df_err);
        }
        let parts = drive_with_pump(
            table.expand_parts(&self.request, &mut cx, self.concurrency),
            &io.pump,
        )
        .await
        .map_err(vortex_to_df_err)?;
        parts.into_iter().map(|part| self.finish(part)).collect()
    }

    fn finish(&self, part: PlanPart) -> DFResult<Arc<Plan>> {
        let plan = wrap_vortex_plan_with_bloom_index(
            part.plan,
            &part.rows,
            self.bloom_index.as_ref(),
            self.runtime_bloom.as_deref(),
        );
        if !self.request.needs.row_address {
            return Ok(plan);
        }
        if plan.row_count() != part.rows.end - part.rows.start {
            return Err(DataFusionError::Internal(format!(
                "a part of rows {:?} planned {} rows for row addresses",
                part.rows,
                plan.row_count()
            )));
        }
        wrap_plan_with_row_address(plan, part.rows.start).map_err(vortex_to_df_err)
    }
}

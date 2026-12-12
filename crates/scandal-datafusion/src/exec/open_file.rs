//! Planning a scan's table: expanding the table plan for the scan's request into parts placed in
//! the table's row domain, whether each file's format opened it at registration or opens it now.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::{PlanPart, PrunedZones, ScanRequest};
use scandal::plan::{IoCx, Plan};
use scandal::scan::Scan;
use scandal_tokio::SharedIoPump;

use crate::provider::{drive_with_pump, vortex_to_df_err};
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

    /// Plans `table`, whose objects the scan registered on `io`'s scheduler, as its parts in
    /// the table's row domain, each with what the engine layers on top: the zone bloom filters
    /// the host keeps for the part's rows, and the rows' table row numbers as addresses.
    pub(super) async fn plan(
        &self,
        table: &Arc<Plan>,
        io: &mut IoCx<'_>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Vec<Arc<Plan>>> {
        let parts = drive_with_pump(
            table.expand_parts(&self.request, io, self.concurrency),
            pump,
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
        if !self.request.hints.row_address {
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

/// Credits zones pruned while planning to a scan's telemetry.
pub(crate) trait CreditPruned {
    /// Credits the zones pruned so far to `scan`'s telemetry.
    fn credit(&self, scan: &Scan);
}

impl CreditPruned for PrunedZones {
    fn credit(&self, scan: &Scan) {
        scan.record_static_zones_pruned(self.static_zones());
        scan.record_dynamic_zones_pruned(self.dynamic_zones());
    }
}

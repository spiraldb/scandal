//! Planning one file of a scan: expanding the table plan's node for the file for the scan's
//! request, whether its format opened the file at registration or opens it now.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::{PrunedZones, ScanRequest};
use scandal::plan::{IoCx, Plan};
use scandal::scan::Scan;
use scandal_tokio::SharedIoPump;

use crate::provider::{drive_with_pump, vortex_to_df_err};
use crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index;
use crate::rules::topk_probe::wrap_file_plan_with_row_address;
use crate::rules::{RuntimeBloomAttachment, VortexZoneBloomIndex};

/// Plans each file of one scan from one [`ScanRequest`]: the file's node decides its plan,
/// crediting what it pruned to the request's [`PrunedZones`]; this adds only what the engine
/// layers on top of every file's plan.
pub(super) struct FilePlanner {
    request: Arc<ScanRequest>,
    /// How many files of a unit holding several expand at once.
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

    /// Plans `file`, unit `file_idx` of the table (a file, or the whole table when one node
    /// spans its objects), whose objects the scan registered on `io`'s scheduler.
    pub(super) async fn plan(
        &self,
        file_idx: usize,
        file: &Arc<Plan>,
        io: &mut IoCx<'_>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Arc<Plan>> {
        let planned = drive_with_pump(file.expand_files(&self.request, io, self.concurrency), pump)
            .await
            .map_err(vortex_to_df_err)?;
        let mut plan = wrap_vortex_plan_with_bloom_index(
            planned,
            file_idx,
            self.bloom_index.as_ref(),
            self.runtime_bloom.as_deref(),
        );
        if self.request.hints.row_address {
            let file_id = u32::try_from(file_idx)
                .map_err(|_| DataFusionError::Execution("file_idx exceeds u32".to_string()))?;
            plan = wrap_file_plan_with_row_address(plan, file_id).map_err(vortex_to_df_err)?;
        }
        Ok(plan)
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

//! Planning one file of a scan through the declarative format API, whether registration kept
//! its metadata or the scan opens it now.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::FilePlan;
use scandal::format::ScanRequest;
use scandal::io::ObjectId;
use scandal::plan::{IoCx, Plan};
use scandal::scan::Scan;
use scandal_tokio::SharedIoPump;

use crate::provider::{ScandalFile, drive_with_pump, registered_spec, vortex_to_df_err};
use crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index;
use crate::rules::topk_probe::wrap_file_plan_with_row_address;
use crate::rules::{RuntimeBloomAttachment, VortexZoneBloomIndex};

/// Plans each file of one scan from one [`ScanRequest`]: from the file's metadata when
/// registration kept it, otherwise from metadata its format opens now. Either way the file's
/// format decides the plan; this adds only what the engine layers on top of every file's plan.
pub(super) struct FilePlanner {
    request: Arc<ScanRequest>,
    runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
    bloom_index: Option<Arc<VortexZoneBloomIndex>>,
    pruned: Arc<PlanningPruned>,
}

/// Zones the files' formats pruned while planning, before the scan saw them.
#[derive(Debug, Default)]
pub(crate) struct PlanningPruned {
    static_zones: AtomicU64,
    dynamic_zones: AtomicU64,
}

impl PlanningPruned {
    /// `zones` pruned by dynamic conjuncts before any file was planned.
    pub(super) fn dynamic(zones: u64) -> Self {
        Self {
            static_zones: AtomicU64::new(0),
            dynamic_zones: AtomicU64::new(zones),
        }
    }

    fn record(&self, plan: &FilePlan) {
        self.static_zones
            .fetch_add(plan.static_zones_pruned, Ordering::Relaxed);
        self.dynamic_zones
            .fetch_add(plan.dynamic_zones_pruned, Ordering::Relaxed);
    }

    /// Credits the zones pruned so far to `scan`'s telemetry.
    pub(crate) fn credit(&self, scan: &Scan) {
        scan.record_static_zones_pruned(self.static_zones.load(Ordering::Acquire));
        scan.record_dynamic_zones_pruned(self.dynamic_zones.load(Ordering::Acquire));
    }
}

impl FilePlanner {
    pub(super) const fn new(request: Arc<ScanRequest>, pruned: Arc<PlanningPruned>) -> Self {
        Self {
            request,
            runtime_bloom: None,
            bloom_index: None,
            pruned,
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

    /// Plans `file`, file `file_idx` of the scan, registered as `object` on `io`'s scheduler.
    pub(super) async fn plan(
        &self,
        file_idx: usize,
        object: ObjectId,
        file: &ScandalFile,
        io: &mut IoCx<'_>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Arc<Plan>> {
        let metadata = match file.metadata() {
            Some(metadata) => Arc::clone(metadata),
            None => {
                let spec = registered_spec(io.scheduler(), object)?;
                drive_with_pump(file.format().open(&spec, io), pump)
                    .await
                    .map_err(vortex_to_df_err)?
            }
        };
        let file_plan =
            drive_with_pump(FilePlan::expand(metadata.as_ref(), &self.request, io), pump)
                .await
                .map_err(vortex_to_df_err)?;
        self.pruned.record(&file_plan);
        let mut plan = wrap_vortex_plan_with_bloom_index(
            file_plan.plan,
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

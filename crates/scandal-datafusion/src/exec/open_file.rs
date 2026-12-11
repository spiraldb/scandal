//! Planning one file of a scan through the declarative format API, whether registration kept
//! its metadata or the scan opens it now.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::FileScanRequest;
use scandal::io::ObjectId;
use scandal::plan::{IoCx, Plan};
use scandal_tokio::SharedIoPump;

use crate::provider::{ScandalFile, drive_with_pump, vortex_to_df_err};
use crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index;
use crate::rules::topk_probe::wrap_file_plan_with_row_address;
use crate::rules::{RuntimeBloomAttachment, VortexZoneBloomIndex};

/// Plans each file of one scan from one [`FileScanRequest`]: from the file's metadata when
/// registration kept it, otherwise from metadata its format opens now. Either way the file's
/// format decides the plan; this adds only what the engine layers on top of every file's plan.
pub(super) struct FilePlanner {
    request: Arc<FileScanRequest>,
    runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
    bloom_index: Option<Arc<VortexZoneBloomIndex>>,
    dynamic_zones_pruned: Arc<AtomicU64>,
}

impl FilePlanner {
    pub(super) const fn new(
        request: Arc<FileScanRequest>,
        dynamic_zones_pruned: Arc<AtomicU64>,
    ) -> Self {
        Self {
            request,
            runtime_bloom: None,
            bloom_index: None,
            dynamic_zones_pruned,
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
            None => drive_with_pump(file.format().open(object, io), pump)
                .await
                .map_err(vortex_to_df_err)?,
        };
        let file_plan = drive_with_pump(metadata.plan(object, &self.request, io), pump)
            .await
            .map_err(vortex_to_df_err)?;
        self.dynamic_zones_pruned
            .fetch_add(file_plan.dynamic_zones_pruned, Ordering::Relaxed);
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

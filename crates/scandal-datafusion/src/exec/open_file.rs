//! Planning one file of a scan through the declarative format API, whether registration cached
//! its metadata or the scan opens it now.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::common::{DataFusionError, Result as DFResult};
use scandal::format::{FileFormat, FileScanRequest};
use scandal::io::ObjectId;
use scandal::plan::{IoCx, Plan};
use scandal_tokio::SharedIoPump;

use crate::provider::{CachedFileMetadata, ScandalFormat, drive_with_pump, vortex_to_df_err};
use crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index;
use crate::rules::topk_probe::wrap_file_plan_with_row_address;
use crate::rules::{RuntimeBloomAttachment, VortexZoneBloomIndex};

/// Plans each file of one scan from one [`FileScanRequest`]: the file's cached metadata when
/// registration kept it, otherwise metadata its format opens now. Either way the format decides
/// the plan; this adds only what the engine layers on top of every file's plan.
pub(super) struct FilePlanner {
    format: ScandalFormat,
    file_format: Option<Arc<dyn FileFormat>>,
    request: Arc<FileScanRequest>,
    runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
    vortex_bloom_index: Option<Arc<VortexZoneBloomIndex>>,
    dynamic_zones_pruned: Arc<AtomicU64>,
}

impl FilePlanner {
    pub(super) fn new(
        format: ScandalFormat,
        file_format: Option<Arc<dyn FileFormat>>,
        request: Arc<FileScanRequest>,
        dynamic_zones_pruned: Arc<AtomicU64>,
    ) -> Self {
        Self {
            format,
            file_format,
            request,
            runtime_bloom: None,
            vortex_bloom_index: None,
            dynamic_zones_pruned,
        }
    }

    /// Wraps Vortex plans with run-time bloom evidence from `runtime_bloom` and `index`.
    pub(super) fn with_vortex_blooms(
        mut self,
        runtime_bloom: Option<Arc<RuntimeBloomAttachment>>,
        index: Option<Arc<VortexZoneBloomIndex>>,
    ) -> Self {
        self.runtime_bloom = runtime_bloom;
        self.vortex_bloom_index = index;
        self
    }

    /// Plans file `file_idx` of the scan, registered as `object` on `io`'s scheduler.
    pub(super) async fn plan(
        &self,
        file_idx: usize,
        object: ObjectId,
        cached: Option<&CachedFileMetadata>,
        io: &mut IoCx<'_>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Arc<Plan>> {
        let file = match cached.and_then(CachedFileMetadata::shared_file_metadata) {
            Some(file) => file,
            None => {
                let format = self.file_format.as_ref().ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "{:?} files are not planned through a FileFormat",
                        self.format
                    ))
                })?;
                drive_with_pump(format.open(object, io), pump)
                    .await
                    .map_err(vortex_to_df_err)?
            }
        };
        let file_plan = drive_with_pump(file.plan(object, &self.request, io), pump)
            .await
            .map_err(vortex_to_df_err)?;
        self.dynamic_zones_pruned
            .fetch_add(file_plan.dynamic_zones_pruned, Ordering::Relaxed);
        let mut plan = file_plan.plan;
        if self.format == ScandalFormat::Vortex
            && (self.runtime_bloom.is_some() || self.vortex_bloom_index.is_some())
        {
            plan = wrap_vortex_plan_with_bloom_index(
                plan,
                file_idx,
                self.vortex_bloom_index.as_ref(),
                self.runtime_bloom.as_deref(),
            );
        }
        if self.request.hints.row_address {
            let file_id = u32::try_from(file_idx)
                .map_err(|_| DataFusionError::Execution("file_idx exceeds u32".to_string()))?;
            plan = wrap_file_plan_with_row_address(plan, file_id).map_err(vortex_to_df_err)?;
        }
        Ok(plan)
    }
}

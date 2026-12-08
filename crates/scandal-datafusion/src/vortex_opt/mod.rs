// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Scan v3 execution bridge ([`ScandalVortexSource`] / [`VortexScanV3RewriteRule`]) and opt-in
//! DataFusion physical optimizer rules exploiting `scandal` + `scandal-vortex` over standard
//! `vortex-datafusion` [`VortexSource`] tables:
//!
//! 1. [`VortexTopKOptimizeRule`]: best-first file & zone scheduling ([`PriorityOrder`]) plus
//!    late-materialized Top-K (`VortexLateMaterializeExec -> SortExec -> narrow ScandalVortexSource`)
//!    using Scan v3's sparse `Selection::IncludeByIndex` chunk-skipping probe.
//! 2. [`VortexUnnestOptimizeRule`]: pushes `UnnestExec` (+ subfield projections and element/mixed
//!    filters) into Scan v3's `Emit::Unnest` with `RunEnd`-encoded parent columns.
//! 3. [`VortexAggregatePushdownRule`]: pushes ungrouped `COUNT(*)`, `COUNT`, `MIN`, `MAX`, `SUM`,
//!    and `AVG` (over bare columns or scalar expressions) into `Emit::Aggregate` for zero-I/O
//!    file- and zone-statistic folding, plus compressed streaming partial `GROUP BY` / `DISTINCT`
//!    into `Emit::GroupBy`.
//!
//! [`PriorityOrder`]: scandal::scan::PriorityOrder

mod aggregate;
mod file_id;
mod opener;
mod scan_v3;
mod source;
#[cfg(test)]
mod tests;
mod topk;
mod unnest;

use std::borrow::Cow;
use std::sync::Arc;

use datafusion_common::Result as DFResult;
use datafusion_common::exec_datafusion_err;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::TaskContext;
use datafusion_execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::ExecutionPlan;
use object_store::ObjectStore;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::VortexFile;
use vortex::io::InstrumentedReadAt;
use vortex::io::VortexReadAt;
use vortex::metrics::Label;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::CachedVortexMetadata;
use vortex_datafusion::_scan_engine::PARTITION_LABEL;
use vortex_datafusion::_scan_engine::PATH_LABEL;
use vortex_datafusion::_scan_engine::StoreCaches;
use vortex_datafusion::_scan_engine::VortexReaderFactory;
use vortex_datafusion::_scan_engine::is_cached_metadata_valid;
use vortex_datafusion::VortexSource;

pub use crate::runtime::DataFusionMemoryAccountant;
pub use aggregate::VortexAggregatePushdownRule;
pub use source::ScandalVortexSource;
pub use source::VortexScanV3RewriteRule;
pub use source::install_vortex_v3_scan_rule;
pub use topk::DEFAULT_LATE_MATERIALIZE_MAX_ROWS;
pub use topk::VortexTopKOptimizeRule;
pub use unnest::VortexUnnestOptimizeRule;

use self::source::V3StoreCaches;

/// Installs [`VortexScanV3RewriteRule`], [`VortexTopKOptimizeRule`], [`VortexUnnestOptimizeRule`],
/// and [`VortexAggregatePushdownRule`] into a DataFusion physical optimizer rule pipeline.
///
/// Prepends [`VortexScanV3RewriteRule`] so `DataSourceExec(VortexSource)` nodes are upgraded to
/// [`ScandalVortexSource`], places [`VortexTopKOptimizeRule`] and [`VortexUnnestOptimizeRule`]
/// immediately before DataFusion's post-optimization `FilterPushdown(Post)` pass so Top-K and join
/// dynamic filters wire directly into the narrowed/unnested scans, and appends
/// [`VortexAggregatePushdownRule`] after `FilterPushdown(Post)` so every pushed `WHERE` predicate
/// is already visible inside the source.
pub fn install_vortex_v3_optimizer_rules(
    rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
) {
    install_vortex_v3_scan_rule(rules);

    let topk_rule: Arc<dyn PhysicalOptimizerRule + Send + Sync> =
        Arc::new(VortexTopKOptimizeRule::default());
    let unnest_rule: Arc<dyn PhysicalOptimizerRule + Send + Sync> =
        Arc::new(VortexUnnestOptimizeRule);
    let agg_rule: Arc<dyn PhysicalOptimizerRule + Send + Sync> =
        Arc::new(VortexAggregatePushdownRule);

    if let Some(pos) = rules
        .iter()
        .rposition(|r| r.name() == "FilterPushdown(Post)")
    {
        rules.insert(pos, unnest_rule);
        rules.insert(pos, topk_rule);
    } else {
        rules.push(topk_rule);
        rules.push(unnest_rule);
    }
    rules.push(agg_rule);
}

/// Shared helper to resolve object store, reader factory, and store caches for a
/// [`ScandalVortexSource`].
pub(crate) fn resolve_store_and_caches(
    source: &ScandalVortexSource,
    object_store_url: &ObjectStoreUrl,
    context: &Arc<TaskContext>,
) -> DFResult<(
    Arc<dyn VortexReaderFactory>,
    CacheScope,
    StoreCaches,
    V3StoreCaches,
)> {
    let object_store: Arc<dyn ObjectStore> =
        context.runtime_env().object_store(object_store_url)?;
    Ok(source.resolve_caches_for_store(&object_store, object_store_url))
}

/// Opens a [`VortexFile`] reusing [`VortexSource`]'s footer metadata cache and instrumented reader.
pub(crate) async fn open_vortex_file_for_opt(
    source: &ScandalVortexSource,
    reader_factory: &Arc<dyn VortexReaderFactory>,
    cache_scope: &CacheScope,
    file: &PartitionedFile,
    partition: usize,
) -> DFResult<(VortexFile, Arc<dyn VortexReadAt>)> {
    let vx = source.inner();
    let labels = vec![
        Label::new(PATH_LABEL, file.path().to_string()),
        Label::new(PARTITION_LABEL, partition.to_string()),
    ];
    let raw_reader = reader_factory
        .create_reader(file, vx.session())
        .map_err(|e| exec_datafusion_err!("Failed to create Vortex reader: {e}"))?;
    let reader: Arc<dyn VortexReadAt> = Arc::new(InstrumentedReadAt::new_with_labels(
        raw_reader,
        vx.metrics_registry().as_ref(),
        labels.clone(),
    ));

    let cached_footer = vx
        .file_metadata_cache()
        .and_then(|cache| cache.get(file.path()))
        .filter(|entry| is_cached_metadata_valid(entry, &file.object_meta))
        .and_then(|entry| {
            entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedVortexMetadata>()
                .filter(|meta| meta.matches_scope(cache_scope))
                .map(|meta| meta.footer().clone())
        });
    let footer_cache_hit = cached_footer.is_some();

    let mut open_opts = vx
        .session()
        .open_options()
        .with_file_size(file.object_meta.size)
        .with_metrics_registry(Arc::clone(vx.metrics_registry()))
        .with_labels(labels);
    if let Some(footer) = cached_footer {
        open_opts = open_opts.with_footer(footer);
    }

    let vxf = open_opts
        .open_read(Arc::clone(&reader))
        .await
        .map_err(|e| exec_datafusion_err!("Failed to open Vortex file {e}"))?;

    if !footer_cache_hit && let Some(cache) = vx.file_metadata_cache() {
        let entry = CachedFileMetadataEntry::new(
            file.object_meta.clone(),
            Arc::new(CachedVortexMetadata::new(&vxf, cache_scope.clone())),
        );
        cache.put(file.path(), entry);
    }

    Ok((vxf, reader))
}

/// Extracts `(&FileScanConfig, Cow<'_, ScandalVortexSource>)` from a `DataSourceExec` backed by
/// either [`ScandalVortexSource`] or a raw [`VortexSource`].
pub(crate) fn extract_v3_vortex_source(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(&FileScanConfig, Cow<'_, ScandalVortexSource>)> {
    let ds_exec = plan.downcast_ref::<DataSourceExec>()?;
    let fsc = ds_exec.data_source().downcast_ref::<FileScanConfig>()?;
    if let Some(svx) = fsc.file_source().downcast_ref::<ScandalVortexSource>() {
        return Some((fsc, Cow::Borrowed(svx)));
    }
    if let Some(vx) = fsc.file_source().downcast_ref::<VortexSource>() {
        return Some((
            fsc,
            Cow::Owned(ScandalVortexSource::from_vortex_source(vx.clone())),
        ));
    }
    None
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`ScandalVortexSource`] wrapper around upstream [`VortexSource`] plus [`VortexScanV3RewriteRule`]
//! for executing DataFusion `DataSourceExec` scans through `scandal` and `scandal-vortex` while
//! keeping upstream `vortex-datafusion` completely v1-clean.

use std::convert::Infallible;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;

use datafusion_common::Result as DFResult;
use datafusion_common::config::ConfigOptions;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::Transformed;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroupPartitioner;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::conjunction;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::PhysicalExpr;
use datafusion_physical_plan::SortOrderPushdownResult;
use datafusion_physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion_physical_plan::filter_pushdown::PushedDown;
use datafusion_physical_plan::filter_pushdown::PushedDownPredicate;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::Mutex;
use scandal::ObjectLatencyProfile;
use scandal::plan::FieldId;
use scandal_vortex::VortexQueryPlanCache;
use scandal_vortex::VortexSharedState;
use scandal_vortex::natural_chunk_boundaries;
use vortex::io::VortexReadAt;
use vortex::layout::LayoutRef;
use vortex::session::VortexSession;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::DefaultVortexReaderFactory;
use vortex_datafusion::_scan_engine::FileCache;
use vortex_datafusion::_scan_engine::NaturalSplits;
use vortex_datafusion::_scan_engine::ObjectGeneration;
use vortex_datafusion::_scan_engine::StoreCaches;
use vortex_datafusion::_scan_engine::VortexReaderFactory;
use vortex_datafusion::_scan_engine::shared_weak_entry;
use vortex_datafusion::VortexSource;
use vortex_utils::aliases::dash_map::DashMap;
use vortex_utils::aliases::dash_map::Entry;
use vortex_utils::aliases::hash_map::HashMap;

use super::scan_v3::ScandalVortexOpener;
use super::scan_v3::SharedV3AttachArgs;
use super::scan_v3::SharedV3FileIo;
use super::scan_v3::SharedV3FileScans;

/// Per-store Scan v3 file caches (decoded zone stats, dictionary caches, layout slots, and shared
/// per-file `IoScheduler` + `SharedIoPoller`).
#[derive(Clone)]
pub(crate) struct V3StoreCaches {
    scope: CacheScope,
    /// Storage tier of this store's objects, from its URL scheme (see [`latency_profile_for_store`]).
    pub(crate) latency_profile: ObjectLatencyProfile,
    pub(crate) scan_v3_states: Arc<FileCache<Weak<VortexSharedState>>>,
    pub(crate) scan_v3_ios: Arc<FileCache<Weak<SharedV3FileIo>>>,
}

impl V3StoreCaches {
    pub(crate) fn new(scope: CacheScope, latency_profile: ObjectLatencyProfile) -> Self {
        Self {
            scope,
            latency_profile,
            scan_v3_states: Arc::default(),
            scan_v3_ios: Arc::default(),
        }
    }

    pub(crate) fn matches_scope(&self, scope: &CacheScope) -> bool {
        self.scope.matches(scope)
    }
}

/// [`ObjectLatencyProfile`] for objects behind `url`, keyed on its scheme.
///
/// `ObjectStoreReadAt` reports the object-storage coalesce preset for every store, including
/// `LocalFileSystem`, so the reader cannot tell local from remote; the URL can.
/// `file://` -> NVMe, `memory://` -> in-memory, anything else -> cloud object store.
pub(crate) fn latency_profile_for_store(url: &ObjectStoreUrl) -> ObjectLatencyProfile {
    let scheme = url
        .as_str()
        .split_once(':')
        .map_or("", |(scheme, _)| scheme);
    match scheme {
        "file" => ObjectLatencyProfile::nvme(),
        "memory" => ObjectLatencyProfile::in_memory(),
        _ => ObjectLatencyProfile::object_store(),
    }
}

/// Returns the live V3 [`VortexSharedState`] matching `meta`, or creates a new one.
pub(crate) fn shared_scan_v3_state(
    scan_v3_states: &FileCache<Weak<VortexSharedState>>,
    meta: &ObjectMeta,
) -> Arc<VortexSharedState> {
    shared_weak_entry(scan_v3_states, meta, Weak::upgrade, Arc::downgrade, || {
        Ok::<_, Infallible>(Arc::new(
            VortexSharedState::new().with_defer_canonical(true),
        ))
    })
    .unwrap_or_else(|e| match e {})
}

/// Returns the live V3 [`SharedV3FileIo`] matching `meta`, or creates a new one configured from
/// `session`'s optional [`scandal::ScanV3SessionExt`] budget/limits.
pub(crate) fn shared_scan_v3_file_io(
    scan_v3_ios: &FileCache<Weak<SharedV3FileIo>>,
    session: &VortexSession,
    meta: &ObjectMeta,
    read_at: Arc<dyn VortexReadAt>,
    latency_profile: ObjectLatencyProfile,
) -> Arc<SharedV3FileIo> {
    shared_weak_entry(scan_v3_ios, meta, Weak::upgrade, Arc::downgrade, || {
        Ok::<_, Infallible>(Arc::new(SharedV3FileIo::new(
            session,
            meta.location.as_ref(),
            read_at,
            meta.size,
            latency_profile,
        )))
    })
    .unwrap_or_else(|e| match e {})
}

/// Return the cached [`NaturalSplits`] for `meta`'s generation using `scandal-vortex`'s
/// layout-slot chunk inspection (avoiding V1 `LayoutReader` creation).
pub(crate) fn natural_splits_for_v3_file(
    natural_splits: &FileCache<Arc<NaturalSplits>>,
    meta: &ObjectMeta,
    layout: &LayoutRef,
    split_cols: Option<&[FieldId]>,
    shared_state: &VortexSharedState,
) -> DFResult<Arc<NaturalSplits>> {
    if let Some(entry) = natural_splits.get(&meta.location)
        && entry.value().0.matches_meta(meta)
    {
        return Ok(Arc::clone(&entry.value().1));
    }

    let generation = ObjectGeneration::from_meta(meta);
    let compute = || -> DFResult<Arc<NaturalSplits>> {
        let row_boundaries = natural_chunk_boundaries(layout, split_cols, shared_state)
            .map_err(|e| exec_datafusion_err!("Failed to compute V3 natural splits: {e}"))?;
        Ok(Arc::new(NaturalSplits::new(row_boundaries, meta.size)))
    };
    match natural_splits.entry(meta.location.clone()) {
        Entry::Occupied(mut entry) => {
            if entry.get().0 == generation {
                return Ok(Arc::clone(&entry.get().1));
            }
            let splits = compute()?;
            entry.insert((generation, Arc::clone(&splits)));
            Ok(splits)
        }
        Entry::Vacant(entry) => {
            let splits = compute()?;
            entry.insert((generation, Arc::clone(&splits)));
            Ok(splits)
        }
    }
}

/// `scandal`-backed DataFusion [`FileSource`] wrapping an upstream [`VortexSource`].
///
/// Keeps upstream `vortex-datafusion::VortexSource` completely untouched while holding Scan v3
/// blueprint caches, per-execution [`SharedV3FileScans`] coordinators, Top-K priority ordering,
/// and late-materialization `file_id` mappings.
#[derive(Clone)]
pub struct ScandalVortexSource {
    inner: VortexSource,
    pub(crate) scan_v3_plans: Arc<VortexQueryPlanCache>,
    pub(crate) scan_v3_exec: Arc<Mutex<Vec<Weak<SharedV3FileScans>>>>,
    pub(crate) v3_store_caches: Arc<DashMap<ObjectStoreUrl, V3StoreCaches>>,
    pub(crate) scan_v3_priority_order: Option<(String, bool)>,
    pub(crate) file_id_map: Option<Arc<HashMap<ObjectPath, u32>>>,
}

impl ScandalVortexSource {
    /// Wraps an existing [`VortexSource`] for Scan v3 execution.
    #[must_use]
    pub fn from_vortex_source(inner: VortexSource) -> Self {
        Self {
            inner,
            scan_v3_plans: Arc::default(),
            scan_v3_exec: Arc::new(Mutex::new(Vec::new())),
            v3_store_caches: Arc::new(DashMap::default()),
            scan_v3_priority_order: None,
            file_id_map: None,
        }
    }

    /// Creates a new [`ScandalVortexSource`] for `table_schema` and `session`.
    #[must_use]
    pub fn new(table_schema: TableSchema, session: VortexSession) -> Self {
        Self::from_vortex_source(VortexSource::new(table_schema, session))
    }

    /// Returns a reference to the wrapped [`VortexSource`].
    #[must_use]
    pub fn inner(&self) -> &VortexSource {
        &self.inner
    }

    /// Resets per-execution shared scan coordinators after mutating source configuration.
    pub(crate) fn reset_scan_v3_exec(&mut self) {
        self.scan_v3_exec = Arc::new(Mutex::new(Vec::new()));
    }

    /// Mutates the wrapped [`VortexSource`] and resets execution coordinators.
    pub(crate) fn inner_mut(&mut self) -> &mut VortexSource {
        self.reset_scan_v3_exec();
        &mut self.inner
    }

    pub(crate) fn resolve_caches_for_store(
        &self,
        object_store: &Arc<dyn ObjectStore>,
        object_store_url: &ObjectStoreUrl,
    ) -> (
        Arc<dyn VortexReaderFactory>,
        CacheScope,
        StoreCaches,
        V3StoreCaches,
    ) {
        let (vortex_reader_factory, cache_scope) = match self.inner.vortex_reader_factory() {
            Some(factory) => (Arc::clone(factory), CacheScope::reader_factory(factory)),
            None => (
                Arc::new(DefaultVortexReaderFactory::new(Arc::clone(object_store)))
                    as Arc<dyn VortexReaderFactory>,
                CacheScope::object_store(object_store),
            ),
        };

        let store_caches_map = self.inner.store_caches();
        let caches = if let Some(entry) = store_caches_map.get(object_store_url)
            && entry.matches_scope(&cache_scope)
        {
            entry.clone()
        } else {
            match store_caches_map.entry(object_store_url.clone()) {
                Entry::Occupied(mut entry) => {
                    if !entry.get().matches_scope(&cache_scope) {
                        entry.insert(StoreCaches::new(cache_scope.clone()));
                    }
                    entry.get().clone()
                }
                Entry::Vacant(entry) => entry.insert(StoreCaches::new(cache_scope.clone())).clone(),
            }
        };

        let v3_caches = if let Some(entry) = self.v3_store_caches.get(object_store_url)
            && entry.matches_scope(&cache_scope)
        {
            entry.clone()
        } else {
            match self.v3_store_caches.entry(object_store_url.clone()) {
                Entry::Occupied(mut entry) => {
                    if !entry.get().matches_scope(&cache_scope) {
                        entry.insert(V3StoreCaches::new(
                            cache_scope.clone(),
                            latency_profile_for_store(object_store_url),
                        ));
                    }
                    entry.get().clone()
                }
                Entry::Vacant(entry) => entry
                    .insert(V3StoreCaches::new(
                        cache_scope.clone(),
                        latency_profile_for_store(object_store_url),
                    ))
                    .clone(),
            }
        };

        (vortex_reader_factory, cache_scope, caches, v3_caches)
    }
}

impl FileSource for ScandalVortexSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> DFResult<Arc<dyn FileOpener>> {
        let expr_adapter_factory = base_config.expr_adapter_factory.as_ref().map_or_else(
            || Arc::new(DefaultPhysicalExprAdapterFactory) as _,
            Arc::clone,
        );
        let (vortex_reader_factory, cache_scope, caches, v3_caches) =
            self.resolve_caches_for_store(&object_store, &base_config.object_store_url);

        let has_output_ordering =
            !base_config.output_ordering.is_empty() || self.inner.is_ordered();
        let shared_scans = SharedV3FileScans::attach(
            &self.scan_v3_exec,
            SharedV3AttachArgs {
                base_config,
                cache_scope: &cache_scope,
                table_schema: self.inner.table_schema(),
                projection: self.inner.projection_exprs(),
                vortex_predicate: self.inner.vortex_predicate(),
                file_pruning_predicate: self.inner.full_predicate(),
                file_pruning_cache: self.inner.file_pruning_cache(),
                file_metadata_cache: self.inner.file_metadata_cache(),
                file_id_map: self.file_id_map.as_ref(),
                priority_order: self.scan_v3_priority_order.as_ref(),
                options: self.inner.options(),
                has_output_ordering,
                partition,
            },
        );

        let opener = ScandalVortexOpener {
            partition,
            session: self.inner.session().clone(),
            cache_scope,
            vortex_reader_factory,
            projection: self.inner.projection_exprs().clone(),
            filter: self.inner.vortex_predicate().map(Arc::clone),
            file_pruning_predicate: self.inner.full_predicate().map(Arc::clone),
            file_pruning_cache: Arc::clone(self.inner.file_pruning_cache()),
            expr_adapter_factory,
            table_schema: self.inner.table_schema().clone(),
            limit: base_config
                .limit
                .map(|l| u64::try_from(l).unwrap_or(u64::MAX)),
            metrics_registry: Arc::clone(self.inner.metrics_registry()),
            df_metrics: self.inner.df_metrics().clone(),
            segment_sources: Arc::clone(caches.segment_sources()),
            scan_v3_states: v3_caches.scan_v3_states,
            scan_v3_ios: v3_caches.scan_v3_ios,
            latency_profile: v3_caches.latency_profile,
            scan_v3_plans: Arc::clone(&self.scan_v3_plans),
            scan_v3_shared_scans: Some(shared_scans),
            claimed_table_worker: Arc::new(AtomicBool::new(false)),
            scan_v3_priority_order: self.scan_v3_priority_order.clone(),
            file_id_map: self.file_id_map.as_ref().map(Arc::clone),
            natural_splits: Arc::clone(caches.natural_splits()),
            file_schemas: Arc::clone(caches.file_schemas()),
            dynamic_filters: Arc::clone(self.inner.dynamic_filters()),
            has_output_ordering,
            expression_converter: Arc::clone(self.inner.expression_converter()),
            file_metadata_cache: self.inner.file_metadata_cache().map(Arc::clone),
            projection_pushdown: self.inner.options().projection_pushdown,
            scan_concurrency: self.inner.options().scan_concurrency,
        };

        Ok(Arc::new(opener))
    }

    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(self.clone())
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.inner.filter()
    }

    fn exact_filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.inner.exact_filter()
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.inner.metrics()
    }

    fn file_type(&self) -> &str {
        self.inner.file_type()
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
        eq_properties: &EquivalenceProperties,
    ) -> DFResult<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        if order.is_empty() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        if eq_properties.ordering_satisfy(order.iter().cloned())? {
            let mut this = self.clone();
            this.inner_mut().set_ordered(true);
            return Ok(SortOrderPushdownResult::Exact {
                inner: Arc::new(this) as Arc<dyn FileSource>,
            });
        }
        Ok(SortOrderPushdownResult::Unsupported)
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        self.inner.fmt_extra(t, f)
    }

    fn supports_repartitioning(&self) -> bool {
        true
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> DFResult<Option<FileScanConfig>> {
        if config.file_compression_type.is_compressed() {
            return Ok(None);
        }
        let can_prune = output_ordering.is_none()
            && config.output_ordering.is_empty()
            && !config.preserve_order
            && config.output_partitioning.is_none()
            && !self.inner.is_ordered()
            && self.inner.table_schema().table_partition_cols().is_empty()
            && self
                .inner
                .full_predicate()
                .is_some_and(|predicate| self.inner.file_pruning_cache().is_static(predicate));
        let pruned_groups = can_prune
            .then(|| self.inner.prune_file_groups(config))
            .flatten();
        let input_groups = pruned_groups.as_deref().unwrap_or(&config.file_groups);
        let file_groups = match FileGroupPartitioner::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_min_size(repartition_file_min_size)
            .with_preserve_order_within_groups(output_ordering.is_some())
            .repartition_file_groups(input_groups)
        {
            Some(groups) => groups,
            None if pruned_groups.is_some() => input_groups.to_vec(),
            None => return Ok(None),
        };
        let mut repartitioned = if pruned_groups.is_some() {
            FileScanConfigBuilder::from(config.clone())
                .with_statistics(config.statistics().to_inexact())
                .build()
        } else {
            config.clone()
        };
        repartitioned.file_groups = file_groups;
        Ok(Some(repartitioned))
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        if filters.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![],
            ));
        }

        let mut source = self.clone();
        source.reset_scan_v3_exec();

        let new_full = match source.inner.full_predicate().map(Arc::clone) {
            Some(predicate) => Some(conjunction(
                std::iter::once(predicate).chain(filters.iter().map(Arc::clone)),
            )),
            None => Some(conjunction(filters.iter().map(Arc::clone))),
        };
        source.inner.set_full_predicate(new_full);

        if !source.inner.options().predicate_pushdown {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(vec![
                PushedDown::No;
                filters.len()
            ])
            .with_updated_node(Arc::new(source) as _));
        }

        let mut dynamic = Vec::new();
        let supported_filters = filters
            .into_iter()
            .map(|expr| {
                if DynamicFilterTracking::classify(&expr).contains_dynamic_filter() {
                    dynamic.push(Arc::clone(&expr));
                    Ok(PushedDownPredicate::unsupported(expr))
                } else if self
                    .inner
                    .expression_converter()
                    .try_convert(&expr, self.inner.table_schema().table_schema())?
                    .is_some()
                {
                    Ok(PushedDownPredicate::supported(expr))
                } else {
                    Ok(PushedDownPredicate::unsupported(expr))
                }
            })
            .collect::<DFResult<Vec<_>>>()?;

        if dynamic.is_empty()
            && supported_filters
                .iter()
                .all(|p| matches!(p.discriminant, PushedDown::No))
        {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; supported_filters.len()],
            )
            .with_updated_node(Arc::new(source) as _));
        }

        let supported = supported_filters
            .iter()
            .filter_map(|p| match p.discriminant {
                PushedDown::Yes => Some(Arc::clone(&p.predicate)),
                PushedDown::No => None,
            })
            .chain(dynamic);

        let predicate = match source.inner.vortex_predicate().map(Arc::clone) {
            Some(predicate) => conjunction(std::iter::once(predicate).chain(supported)),
            None => conjunction(supported),
        };
        source.inner.set_vortex_predicate(Some(predicate));

        Ok(FilterPushdownPropagation::with_parent_pushdown_result(
            supported_filters.iter().map(|f| f.discriminant).collect(),
        )
        .with_updated_node(Arc::new(source) as _))
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> DFResult<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let merged = self.inner.projection_exprs().try_merge(projection)?;
        source.inner_mut().set_projection(merged);
        Ok(Some(Arc::new(source)))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        self.inner.projection()
    }

    fn table_schema(&self) -> &TableSchema {
        self.inner.table_schema()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }
}

/// Physical optimizer rule upgrading any `DataSourceExec(VortexSource)` in a physical plan to
/// `DataSourceExec(ScandalVortexSource)` so standard [`vortex_datafusion::VortexFormat`] tables
/// execute through `scandal` + `scandal-vortex`.
#[derive(Debug, Default, Clone)]
pub struct VortexScanV3RewriteRule;

impl PhysicalOptimizerRule for VortexScanV3RewriteRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(ds_exec) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(fsc) = ds_exec.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let Some(vx) = fsc.file_source().downcast_ref::<VortexSource>() else {
                return Ok(Transformed::no(node));
            };
            let upgraded = ScandalVortexSource::from_vortex_source(vx.clone());
            let new_fsc = FileScanConfigBuilder::from(fsc.clone())
                .with_source(Arc::new(upgraded))
                .build();
            Ok(Transformed::yes(
                DataSourceExec::from_data_source(new_fsc) as Arc<dyn ExecutionPlan>
            ))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "VortexScanV3Rewrite"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Prepends [`VortexScanV3RewriteRule`] onto DataFusion's physical optimizer pipeline so all
/// [`VortexSource`] scans execute via Scan v3 (`scandal` + `scandal-vortex`).
pub fn install_vortex_v3_scan_rule(rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) {
    if !rules.iter().any(|r| r.name() == "VortexScanV3Rewrite") {
        rules.insert(0, Arc::new(VortexScanV3RewriteRule));
    }
}

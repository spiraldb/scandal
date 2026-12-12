//! `IcebergSnapshotNode` (`LazyNode` impl) with two-phase `expand()` / `expand_query()`,
//! equality-delete rejection (`R7`), and delete-ordinal domain validation.

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::{DType, Field, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use scandal::cache::PlanCacheIdentity;
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity};
use scandal::plan::{
    DeleteSource, EvidenceSource, FieldMask, FieldMaskOps, IoCx, LazyNode, Plan, RowSet, ScanQuery,
    ZoneBounds,
};

/// Iceberg manifest content kind.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ManifestContent {
    Data,
    Deletes,
    EqualityDeletes,
}

/// A single Iceberg data file entry in a snapshot.
#[derive(Clone, Debug)]
pub struct DataFileEntry {
    pub row_count: u64,
    pub min_key: Option<i64>,
    pub max_key: Option<i64>,
    pub data_plan: Arc<Plan>,
    pub delete_source: Option<Arc<dyn DeleteSource>>,
}

/// [`DeleteSource`] wrapper validating that all positional delete ordinals stay strictly within
/// `[0..data_row_count)` (`R7` coordinate-domain invariant for `Plan::Deleted`).
#[derive(Debug)]
struct ValidatedDeleteSource {
    inner: Arc<dyn DeleteSource>,
    data_row_count: u64,
}

impl ValidatedDeleteSource {
    fn validate_row_set(rows: &RowSet, data_row_count: u64, context: &str) -> VortexResult<()> {
        if let Some(bounds) = rows.bounds() {
            vortex_ensure!(
                bounds.end <= data_row_count,
                "Iceberg {context} ordinal {} out of bounds for data file row_count {data_row_count}",
                bounds.end.saturating_sub(1)
            );
        }
        Ok(())
    }

    fn try_new(
        inner: Arc<dyn DeleteSource>,
        data_row_count: u64,
    ) -> VortexResult<Arc<dyn DeleteSource>> {
        match inner.preloaded() {
            scandal::plan::PreloadedDeletes::Lazy => {}
            scandal::plan::PreloadedDeletes::Excluded(mask) => {
                Self::validate_row_set(mask, data_row_count, "initial_mask")?;
            }
            scandal::plan::PreloadedDeletes::Included(keep) => {
                Self::validate_row_set(keep, data_row_count, "initial_keep")?;
            }
        }
        Ok(Arc::new(Self {
            inner,
            data_row_count,
        }))
    }
}

impl DeleteSource for ValidatedDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        self.inner.preloaded()
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        let data_row_count = self.data_row_count;
        Box::pin(async move {
            let deleted = self.inner.fetch_deleted(surviving, io).await?;
            Self::validate_row_set(&deleted, data_row_count, "fetch_deleted")?;
            Ok(deleted)
        })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        self.inner.cache_digest()
    }
}

/// Composite [`DeleteSource`] combining multiple Iceberg positional delete / Puffin DV sources
/// attached to the same data file (`cache_digest()` folds all inner digests deterministically and
/// fails closed with `None` if `sources` is empty or any inner source returns `None`).
#[derive(Debug)]
pub struct ChainedDeleteSource {
    sources: Vec<Arc<dyn DeleteSource>>,
    preloaded_union: Option<RowSet>,
}

impl ChainedDeleteSource {
    /// Combines `sources` into a single [`ChainedDeleteSource`].
    #[must_use]
    pub fn new(sources: Vec<Arc<dyn DeleteSource>>) -> Self {
        let preloaded_union = if !sources.is_empty()
            && sources
                .iter()
                .all(|s| matches!(s.preloaded(), scandal::plan::PreloadedDeletes::Excluded(_)))
        {
            let mut acc = RowSet::empty();
            for s in &sources {
                if let scandal::plan::PreloadedDeletes::Excluded(m) = s.preloaded() {
                    acc = acc.union(m);
                }
            }
            Some(acc)
        } else {
            None
        };
        Self {
            sources,
            preloaded_union,
        }
    }
}

impl DeleteSource for ChainedDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        match &self.preloaded_union {
            Some(mask) => scandal::plan::PreloadedDeletes::Excluded(mask),
            None => scandal::plan::PreloadedDeletes::Lazy,
        }
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        if let Some(pre) = &self.preloaded_union {
            let out = surviving.intersect(pre);
            return Box::pin(async move { Ok(out) });
        }
        let surv = surviving.clone();
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let mut combined = RowSet::empty();
            for src in &self.sources {
                let scope = scheduler.scope();
                let mut sess = scheduler.session(&scope);
                let mut sub_io = IoCx::new(&scheduler, &mut sess, Some(&scope));
                let del = src.fetch_deleted(&surv, &mut sub_io).await?;
                combined = combined.union(&del);
            }
            Ok(combined)
        })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        let mut iter = self.sources.iter();
        let first = iter.next()?.cache_digest()?;
        if self.sources.len() == 1 {
            return Some(first);
        }
        let mut acc = PlanCacheIdentity::new(
            "iceberg.chained_deletes",
            ObjectIdentity::versioned("iceberg://chained_deletes", "v1"),
            0..u64::try_from(self.sources.len()).unwrap_or(u64::MAX),
        )
        .with_delete_digest(first);
        for src in iter {
            acc = acc.with_delete_digest(src.cache_digest()?);
        }
        Some(acc.fingerprint_bytes())
    }
}

#[derive(Debug)]
struct DataFileKeyEvidence {
    row_count: u64,
    root_dtype: DType,
    zone_stats: ZoneStats,
}

impl EvidenceSource for DataFileKeyEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(fp) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let is_key_col = match fp.parts() {
            [] if !self.root_dtype.is_struct() => true,
            [Field::Name(name)] => {
                self.root_dtype
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(name))
                    == Some(0)
            }
            _ => false,
        };
        if !is_key_col {
            return Box::pin(async { Ok(None) });
        }
        let bounds = self.zone_bounds();
        let zones = [Some(self.zone_stats.clone())];
        let res = ZoneStats::bind_stat_array(&zones, &bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }
}

/// `IcebergSnapshotNode` (`LazyNode` impl) with two-phase `expand()` / `expand_query()`
/// (`DELETES` metadata first -> manifest prune -> child `ScanQuery` pushdown -> validated `Plan::Deleted`).
#[derive(Debug)]
pub struct IcebergSnapshotNode {
    row_count: u64,
    dtype: DType,
    manifests: Vec<ManifestContent>,
    files: Vec<DataFileEntry>,
    prune_pred_eq: Option<i64>,
}

impl IcebergSnapshotNode {
    /// Creates a new `IcebergSnapshotNode`.
    #[must_use]
    pub fn new(
        dtype: DType,
        manifests: Vec<ManifestContent>,
        files: Vec<DataFileEntry>,
        prune_pred_eq: Option<i64>,
    ) -> Self {
        let row_count = files.iter().map(|f| f.row_count).sum();
        Self {
            row_count,
            dtype,
            manifests,
            files,
            prune_pred_eq,
        }
    }

    fn is_pruned_by_query_filters(
        &self,
        entry: &DataFileEntry,
        filters: &[BoundExpression],
    ) -> bool {
        if filters.is_empty() || (entry.min_key.is_none() && entry.max_key.is_none()) {
            return false;
        }
        let key_dtype = match &self.dtype {
            DType::Struct(sf, _) => {
                let Some(dt) = sf.field_by_index(0) else {
                    return false;
                };
                dt
            }
            other => other.clone(),
        };
        let cast_bound = |v: i64| -> Option<Scalar> {
            let raw = Scalar::primitive(v, Nullability::Nullable);
            let target = key_dtype.as_nullable();
            if raw.dtype() == &target {
                Some(raw)
            } else {
                raw.cast(&target).ok()
            }
        };
        let min = entry.min_key.and_then(cast_bound);
        let max = entry.max_key.and_then(cast_bound);
        if min.is_none() && max.is_none() {
            return false;
        }
        let ev = DataFileKeyEvidence {
            row_count: entry.row_count,
            root_dtype: self.dtype.clone(),
            zone_stats: ZoneStats {
                is_exact: min.is_some() && max.is_some(),
                min,
                max,
                null_count: None,
                nan_count: (!key_dtype.is_float()).then_some(0),
            },
        };
        let bounds = ev.zone_bounds();
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = sched.scope();
        let mut io_sess = sched.session(&scope);
        let mut io = IoCx::new(&sched, &mut io_sess, Some(&scope));
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        for filter in filters {
            if let Some(proof) = EvidenceEvaluator::compile_falsify(filter)
                && let Some(Ok(mask)) =
                    EvidenceEvaluator::eval_proof_now(&proof, &ev, &bounds, &mut io, &mut ctx)
                && !mask.is_empty()
                && mask.value(0)
            {
                return true;
            }
        }
        false
    }

    async fn expand_inner(
        &self,
        masks: Vec<FieldMask>,
        query: Option<ScanQuery>,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Arc<Plan>> {
        // Phase 1: Inspect DELETES / EqualityDeletes manifests first (`R7`).
        if self.manifests.contains(&ManifestContent::EqualityDeletes) {
            vortex_bail!("Iceberg v2 equality-delete manifests are unsupported");
        }
        if query.as_ref().is_some_and(ScanQuery::is_empty) {
            return Ok(Arc::new(Plan::Concat {
                row_count: 0,
                dtype: self.dtype.clone(),
                children: Vec::new(),
            }));
        }

        let scope = scheduler.scope();
        let mut owned_sess = scheduler.session(&scope);
        let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));

        // Phase 2: Prune data files via file-level min/max stats before attaching DeleteSource.
        let mut surviving = Vec::new();
        for f in &self.files {
            if let (Some(target), Some(min), Some(max)) = (self.prune_pred_eq, f.min_key, f.max_key)
                && (target < min || target > max)
            {
                // Pruned data file -> 0 delete I/O!
                continue;
            }
            if let Some(q) = &query
                && self.is_pruned_by_query_filters(f, &q.filters)
            {
                continue;
            }

            let has_deletes = f.delete_source.is_some();
            if has_deletes {
                vortex_ensure!(
                    f.data_plan.row_count() == f.row_count,
                    "Iceberg DataFileEntry row_count {} does not match data_plan row_count {} before positional delete attachment",
                    f.row_count,
                    f.data_plan.row_count()
                );
            }

            let data_plan = match (f.data_plan.as_ref(), &query) {
                (Plan::Lazy(lazy), Some(q)) if !has_deletes => {
                    lazy.expand(
                        &scandal::format::ScanRequest::from_query(lazy.dtype(), (*q).clone())?,
                        &mut sub_io,
                    )
                    .await?
                }
                (Plan::Lazy(lazy), Some(q)) => {
                    // Positional deletes index into the uncompacted physical file domain `0..f.row_count`
                    // and act as an opaque row filter over file-level aggregates! Ensure we only
                    // forward projection field_masks (no zone-compacting filters or aggregate
                    // short-circuits) beneath `Plan::Deleted`.
                    let proj_only = ScanQuery::from_field_masks(q.field_masks.clone())
                        .with_has_opaque_filters(true);
                    let expanded = lazy
                        .expand(
                            &scandal::format::ScanRequest::from_query(lazy.dtype(), proj_only)?,
                            &mut sub_io,
                        )
                        .await?;
                    vortex_ensure!(
                        expanded.row_count() == f.row_count,
                        "Iceberg lazy data_plan expanded to {} rows (expected uncompacted {} rows for positional deletes)",
                        expanded.row_count(),
                        f.row_count
                    );
                    expanded
                }
                (Plan::Lazy(lazy), None) if !has_deletes => {
                    let q = ScanQuery::from_field_masks(masks.clone());
                    lazy.expand(
                        &scandal::format::ScanRequest::from_query(lazy.dtype(), q)?,
                        &mut sub_io,
                    )
                    .await?
                }
                (Plan::Lazy(lazy), None) => {
                    let q = ScanQuery::from_field_masks(masks.clone());
                    let expanded = lazy
                        .expand(
                            &scandal::format::ScanRequest::from_query(lazy.dtype(), q)?,
                            &mut sub_io,
                        )
                        .await?;
                    vortex_ensure!(
                        expanded.row_count() == f.row_count,
                        "Iceberg lazy data_plan expanded to {} rows (expected uncompacted {} rows for positional deletes)",
                        expanded.row_count(),
                        f.row_count
                    );
                    expanded
                }
                _ => Arc::clone(&f.data_plan),
            };

            if data_plan.row_count() == 0 {
                continue;
            }

            let node = match &f.delete_source {
                Some(del) => {
                    let validated =
                        ValidatedDeleteSource::try_new(Arc::clone(del), data_plan.row_count())?;
                    Arc::new(Plan::Deleted {
                        data: data_plan,
                        deletes: validated,
                    })
                }
                None => data_plan,
            };
            surviving.push(node);
        }

        let total_rows = surviving.iter().map(|p| p.row_count()).sum();
        Ok(Arc::new(Plan::Concat {
            row_count: total_rows,
            dtype: self.dtype.clone(),
            children: surviving,
        }))
    }
}

impl LazyNode for IcebergSnapshotNode {
    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a scandal::format::ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let query = &*request.query_for(self.dtype());
        let masks_owned = query.field_masks.clone();
        let query_owned = query.clone();
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(self.expand_inner(masks_owned, Some(query_owned), scheduler))
    }
}

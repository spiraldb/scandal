//! `IcebergSnapshotNode` (`LazyNode` impl) with two-phase expansion,
//! equality-delete rejection (`R7`), and delete-ordinal domain validation.

#[cfg(test)]
mod tests;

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
use scandal::format::ExpansionRequest;
use scandal::io::ObjectIdentity;
use scandal::plan::{
    DeleteSource, FieldMaskOps, LazyLayout, LazyNode, NodeIo, Plan, RowSet, ZoneBounds, ZoneSource,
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
        io: &'a mut NodeIo<'_>,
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
        io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        if let Some(pre) = &self.preloaded_union {
            let out = surviving.intersect(pre);
            return Box::pin(async move { Ok(out) });
        }
        let surv = surviving.clone();
        let parent = io.child_scope();
        Box::pin(async move {
            let mut combined = RowSet::empty();
            for src in &self.sources {
                let scope = parent.child();
                let mut sess = scope.session();
                let mut sub_io = NodeIo::new(&scope, &mut sess);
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

impl ZoneSource for DataFileKeyEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut NodeIo<'_>,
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

/// Immutable manifest and file metadata. Each expansion evaluates the current
/// request's filters before attaching positional deletes to surviving files.
#[derive(Debug)]
pub struct IcebergSnapshotNode {
    row_count: u64,
    dtype: DType,
    manifests: Vec<ManifestContent>,
    files: Vec<DataFileEntry>,
}

impl IcebergSnapshotNode {
    /// Creates a new `IcebergSnapshotNode`.
    #[must_use]
    pub fn new(dtype: DType, manifests: Vec<ManifestContent>, files: Vec<DataFileEntry>) -> Self {
        let row_count = files.iter().map(|f| f.row_count).sum();
        Self {
            row_count,
            dtype,
            manifests,
            files,
        }
    }

    fn is_pruned_by_query_filters(
        &self,
        entry: &DataFileEntry,
        filters: &[scandal::compile::CompiledConjunct],
        io: &mut NodeIo<'_>,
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
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        for filter in filters {
            if let Some(proof) = &filter.falsify_proof
                && let Some(Ok(mask)) =
                    EvidenceEvaluator::eval_compiled_proof_now(proof, &ev, &bounds, io, &mut ctx)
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
        request: &ExpansionRequest,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Arc<Plan>> {
        // Phase 1: Inspect DELETES / EqualityDeletes manifests first (`R7`).
        if self.manifests.contains(&ManifestContent::EqualityDeletes) {
            vortex_bail!("Iceberg v2 equality-delete manifests are unsupported");
        }
        // Resolve dynamic predicates once so manifest pruning and all child
        // expansions observe the same generation. Snapshot deletes stay here.
        let file = request.for_file(&self.dtype, false);
        let demand = file.demand_for(&self.dtype);
        let deleted_file = file.for_file(&self.dtype, true);
        let prune = demand.compaction_allowed();
        if prune && demand.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            }));
        }

        // Phase 2: Prune data files via file-level min/max stats before attaching DeleteSource.
        let mut surviving = Vec::new();
        for f in &self.files {
            if prune && self.is_pruned_by_query_filters(f, file.open_conjuncts(), io) {
                continue;
            }

            let has_deletes = f.delete_source.is_some();
            let preserve_rows = has_deletes || !prune;
            if preserve_rows && f.data_plan.has_exact_physical_rows() {
                vortex_ensure!(
                    f.data_plan.estimated_physical_rows() == f.row_count,
                    "Iceberg manifest and data plan disagree on physical row count"
                );
            }

            let data_plan = match f.data_plan.as_ref() {
                Plan::Lazy(lazy) => {
                    let child = if has_deletes { &deleted_file } else { &file };
                    lazy.expand(child, io).await?
                }
                _ => Arc::clone(&f.data_plan),
            };
            if preserve_rows {
                vortex_ensure!(
                    data_plan.estimated_physical_rows() == f.row_count
                        && data_plan.has_exact_physical_rows(),
                    "Iceberg file lost its physical row coordinates during expansion"
                );
            }

            if data_plan.is_proven_empty() {
                continue;
            }

            let node = match &f.delete_source {
                Some(del) => {
                    let validated = ValidatedDeleteSource::try_new(
                        Arc::clone(del),
                        data_plan.estimated_physical_rows(),
                    )?;
                    Arc::new(Plan::Deleted {
                        data: data_plan,
                        deletes: validated,
                    })
                }
                None => data_plan,
            };
            surviving.push(node);
        }

        let data = Plan::try_from_partitions(self.dtype.clone(), surviving)?;
        Ok(match request.deletes() {
            Some(deletes) => Arc::new(Plan::Deleted {
                data,
                deletes: ValidatedDeleteSource::try_new(Arc::clone(deletes), self.row_count)?,
            }),
            None => data,
        })
    }
}

impl LazyNode for IcebergSnapshotNode {
    fn layout(&self) -> LazyLayout<'_> {
        // This adapter opens all surviving files inside expand_inner.
        // Retain capacity for the resulting payloads as a single operation.
        LazyLayout::Opaque
    }

    fn has_exact_physical_rows(&self) -> bool {
        true
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(self.expand_inner(request, io))
    }
}

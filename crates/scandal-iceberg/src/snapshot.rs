//! `IcebergSnapshotNode` (`LazyNode` impl) with two-phase expansion,
//! equality-delete rejection (`R7`), and delete-ordinal domain validation.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::data_file::bounds::ManifestBounds;
use crate::table::EXPAND_CONCURRENCY;
use futures::future::BoxFuture;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::cache::PlanCacheIdentity;
use scandal::compile::{CompiledConjunct, ZoneStats};
use scandal::format::ExpansionRequest;
use scandal::io::ObjectIdentity;
use scandal::plan::{
    DeleteSource, FieldId, FieldMaskOps, IoCx, LazyNode, Plan, RowSet, ZoneBounds,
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
            let (surviving, pre) = (surviving.clone(), pre.clone());
            return Box::pin(io.compute(move |_| Ok(surviving.intersect(&pre))));
        }
        let surv = surviving.clone();
        let parent = io.child_scope();
        Box::pin(async move {
            let mut pending = stream::iter((0..self.sources.len()).map(|index| {
                let src = &self.sources[index];
                let scope = parent.child();
                let rows = &surv;
                async move {
                    let mut session = scope.session();
                    src.fetch_deleted(rows, &mut IoCx::new(&scope, &mut session))
                        .await
                }
            }))
            .buffered(EXPAND_CONCURRENCY);
            let mut combined = RowSet::empty();
            let mut session = parent.session();
            let union_io = IoCx::new(&parent, &mut session);
            while let Some(del) = pending.try_next().await? {
                combined = union_io.compute(move |_| Ok(combined.union(&del))).await?;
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
            ObjectIdentity::immutable("iceberg://chained_deletes", "v1"),
            0..u64::try_from(self.sources.len()).unwrap_or(u64::MAX),
        )
        .with_delete_digest(first);
        for src in iter {
            acc = acc.with_delete_digest(src.cache_digest()?);
        }
        Some(acc.fingerprint_bytes())
    }
}

/// Immutable manifest and file metadata. Each expansion evaluates the current
/// request's filters before attaching positional deletes to surviving files.
#[derive(Debug)]
pub struct IcebergSnapshotNode {
    row_count: u64,
    dtype: DType,
    manifests: Vec<ManifestContent>,
    files: Arc<[DataFileEntry]>,
}

impl IcebergSnapshotNode {
    /// Creates a new `IcebergSnapshotNode`.
    pub fn try_new(
        dtype: DType,
        manifests: Vec<ManifestContent>,
        files: Vec<DataFileEntry>,
    ) -> VortexResult<Self> {
        let row_count = files
            .iter()
            .try_fold(0_u64, |total, file| total.checked_add(file.row_count))
            .ok_or_else(|| vortex_err!("Iceberg snapshot physical row count overflow"))?;
        Ok(Self {
            row_count,
            dtype,
            manifests,
            files: files.into(),
        })
    }

    fn prune_files(
        dtype: &DType,
        entries: &[DataFileEntry],
        filters: &[CompiledConjunct],
        ctx: &mut ExecutionCtx,
    ) -> Vec<bool> {
        let key_dtype = match dtype {
            DType::Struct(sf, _) => {
                let Some(dt) = sf.field_by_index(0) else {
                    return vec![false; entries.len()];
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
        let mut start = 0;
        let mut ranges = Vec::with_capacity(entries.len());
        let zones = entries
            .iter()
            .map(|entry| {
                // The snapshot constructor checked the sum of physical row counts.
                ranges.push(start..start + entry.row_count);
                start += entry.row_count;
                let min = entry.min_key.and_then(cast_bound);
                let max = entry.max_key.and_then(cast_bound);
                (min.is_some() || max.is_some()).then_some(ZoneStats {
                    is_exact: min.is_some() && max.is_some(),
                    min,
                    max,
                    null_count: None,
                    nan_count: (!key_dtype.is_float()).then_some(0),
                })
            })
            .collect::<Vec<_>>();
        let bounds = ZoneBounds::Ragged(ranges.into());
        ManifestBounds::rejected(
            filters,
            &bounds,
            |input, agg, stat_dtype| {
                if FieldMaskOps::physical_field(input, dtype) != Some(FieldId(0)) {
                    return Ok(None);
                }
                ZoneStats::bind_stat_array(&zones, &bounds, input.dtype(), agg, stat_dtype)
            },
            ctx,
        )
    }

    async fn expand_inner(
        &self,
        request: &ExpansionRequest,
        io: &mut IoCx<'_>,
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
        let rejected = if prune && !file.open_conjuncts().is_empty() {
            let entries = Arc::clone(&self.files);
            let dtype = self.dtype.clone();
            let filters = file.open_conjuncts().to_vec();
            Some(
                io.compute(move |ctx| Ok(Self::prune_files(&dtype, &entries, &filters, ctx)))
                    .await?,
            )
        } else {
            None
        };
        let eligible = (0..self.files.len())
            .filter(|index| !rejected.as_ref().is_some_and(|mask| mask[*index]));
        let surviving = stream::iter(eligible.map(|index| {
            let f = &self.files[index];
            let child = if f.delete_source.is_some() {
                &deleted_file
            } else {
                &file
            };
            let scope = io.child_scope();
            async move {
                let has_deletes = f.delete_source.is_some();
                let preserve_rows = has_deletes || !prune;
                if preserve_rows && let Some(rows) = f.data_plan.row_domain().exact_rows() {
                    vortex_ensure!(
                        rows == f.row_count,
                        "Iceberg manifest and data plan disagree on physical row count"
                    );
                }

                let data_plan = match f.data_plan.as_ref() {
                    Plan::Lazy(lazy) => {
                        let mut session = scope.session();
                        lazy.expand(child, &mut IoCx::new(&scope, &mut session))
                            .await?
                    }
                    _ => Arc::clone(&f.data_plan),
                };
                let domain = data_plan.row_domain();
                if preserve_rows {
                    vortex_ensure!(
                        domain.exact_rows() == Some(f.row_count),
                        "Iceberg file lost its physical row coordinates during expansion"
                    );
                }

                if domain.exact_rows() == Some(0) {
                    return Ok(None);
                }

                let node = match &f.delete_source {
                    Some(del) => {
                        let validated =
                            ValidatedDeleteSource::try_new(Arc::clone(del), f.row_count)?;
                        Arc::new(Plan::Deleted {
                            data: data_plan,
                            deletes: validated,
                        })
                    }
                    None => data_plan,
                };
                Ok(Some(node))
            }
        }))
        .buffered(EXPAND_CONCURRENCY)
        .try_filter_map(|node| futures::future::ready(Ok(node)))
        .try_collect::<Vec<_>>()
        .await?;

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
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(self.expand_inner(request, io))
    }
}

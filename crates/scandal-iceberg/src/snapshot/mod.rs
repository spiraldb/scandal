//! `IcebergSnapshotNode` (`LazyNode` impl) with two-phase expansion,
//! equality-delete rejection (`R7`), and delete-ordinal domain validation.

mod deletes;
#[cfg(test)]
mod tests;

pub use self::deletes::ChainedDeleteSource;
use self::deletes::ValidatedDeleteSource;

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ProofColumn, ZoneFacts};
use scandal::format::{ExpansionRequest, OpeningEvidence, PlanPart, ZoneInputs};
use scandal::plan::{
    BoundFieldExt, DeleteSource, ExpansionScope, FieldOrdinal, IoContext, LazyNode, Plan, RowSet,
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

/// Immutable manifest and file metadata. Each expansion evaluates the current
/// request's filters before attaching positional deletes to surviving files.
#[derive(Debug)]
pub struct IcebergSnapshotNode {
    row_count: u64,
    dtype: DType,
    files: Arc<[Arc<SnapshotFile>]>,
    scope: ExpansionScope,
}

impl IcebergSnapshotNode {
    /// Creates a new `IcebergSnapshotNode`.
    pub fn try_new(
        dtype: DType,
        manifests: Vec<ManifestContent>,
        files: Vec<DataFileEntry>,
    ) -> VortexResult<Self> {
        if manifests.contains(&ManifestContent::EqualityDeletes) {
            vortex_bail!("Iceberg v2 equality-delete manifests are unsupported");
        }
        let mut row_count = 0_u64;
        let mut scope = ExpansionScope::Independent;
        let mut indexed = Vec::with_capacity(files.len());
        for entry in files {
            if entry.data_plan.has_lazy_nodes() {
                scope = ExpansionScope::Container;
            }
            let start = row_count;
            row_count = start
                .checked_add(entry.row_count)
                .ok_or_else(|| vortex_err!("Iceberg snapshot physical row count overflow"))?;
            indexed.push(Arc::new(SnapshotFile {
                rows: start..row_count,
                entry,
            }));
        }
        Ok(Self {
            row_count,
            dtype,
            files: indexed.into(),
            scope,
        })
    }

    async fn expand_inner(
        &self,
        collect_parts: bool,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        // Only this manifest pass uses this predicate snapshot. The scan binds
        // surviving lazy files as it admits them. Snapshot deletes stay here.
        let file = request.for_file(&self.dtype, false);
        let demand = file.demand_for(&self.dtype);
        if demand.compaction_allowed() && demand.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            }));
        }

        let kept = OpeningEvidence::new(self.row_count, &self.dtype, None, self, file.session())
            .prune(&file, io)
            .await?;
        file.record_pruned(kept.static_zones, kept.dynamic_zones);
        let live = RowSet::from_ranges(kept.windows);
        // Select in the original coordinate space. Core expansion owns ordered
        // admission and child I/O sessions for the surviving files.
        let eligible = self
            .files
            .iter()
            .filter(|file| file.rows.is_empty() || live.overlaps_range(file.rows.clone()))
            .map(|file| file.plan(self.scope, !demand.compaction_allowed()))
            .collect::<VortexResult<Vec<_>>>()?;
        let mut data = Plan::try_from_partitions(self.dtype.clone(), eligible)?;
        if collect_parts && self.scope == ExpansionScope::Container {
            let width = io.admission_width(Some(&file));
            data = data.expand_files(&file, io, width).await?;
        }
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
    fn expansion_scope(&self) -> ExpansionScope {
        self.scope
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        Some(Box::pin(async move {
            let data = self.expand_inner(true, request, io).await?;
            Ok(vec![PlanPart::whole(data, self.row_count)])
        }))
    }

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
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(self.expand_inner(false, request, io))
    }
}

/// An already planned snapshot file. Its delete ordinals refer to the original
/// file even when earlier files have been discarded.
#[derive(Debug)]
struct SnapshotFile {
    rows: Range<u64>,
    entry: DataFileEntry,
}

impl SnapshotFile {
    fn plan(self: &Arc<Self>, scope: ExpansionScope, preserve: bool) -> VortexResult<Arc<Plan>> {
        let data = &self.entry.data_plan;
        if scope == ExpansionScope::Container {
            if (preserve || self.entry.delete_source.is_some())
                && let Some(rows) = data.row_domain().exact_rows()
            {
                vortex_ensure!(
                    rows == self.entry.row_count,
                    "Iceberg manifest and data plan disagree on physical row count"
                );
            }
            return Ok(Arc::new(Plan::Lazy(Arc::<Self>::clone(self))));
        }
        self.attach_deletes(Arc::clone(data), preserve)
    }

    fn attach_deletes(&self, data: Arc<Plan>, preserve: bool) -> VortexResult<Arc<Plan>> {
        let entry = &self.entry;
        if preserve || entry.delete_source.is_some() {
            vortex_ensure!(
                data.row_domain().exact_rows() == Some(entry.row_count),
                "Iceberg file lost its physical row coordinates during expansion"
            );
        }
        match &entry.delete_source {
            Some(source) if entry.row_count != 0 => Ok(Arc::new(Plan::Deleted {
                data,
                deletes: ValidatedDeleteSource::try_new(Arc::clone(source), entry.row_count)?,
            })),
            _ => Ok(data),
        }
    }
}

impl LazyNode for SnapshotFile {
    fn dtype(&self) -> &DType {
        self.entry.data_plan.dtype()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.entry.row_count)
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let child = request.for_file(self.dtype(), self.entry.delete_source.is_some());
            let data = match self.entry.data_plan.as_ref() {
                Plan::Lazy(lazy) => lazy.expand(&child, io).await?,
                _ => Arc::clone(&self.entry.data_plan),
            };
            self.attach_deletes(data, !child.demand_for(self.dtype()).compaction_allowed())
        })
    }
}

impl ZoneInputs for IcebergSnapshotNode {
    type Descriptor = ();

    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<()>> {
        Ok((input.physical_field(&self.dtype) == Some(FieldOrdinal(0))).then_some(()))
    }

    async fn column(
        &self,
        input: &BoundExpression,
        _: &(),
        _demand: &scandal::format::ZoneDemand<'_>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<ProofColumn>> {
        let entries = Arc::clone(&self.files);
        let input = input.clone();
        io.compute(move |_| {
            let key_dtype = input.dtype();
            let cast_bound = |v: i64| -> Option<Scalar> {
                let raw = Scalar::primitive(v, Nullability::Nullable);
                let target = key_dtype.as_nullable();
                if raw.dtype() == &target {
                    Some(raw)
                } else {
                    raw.cast(&target).ok()
                }
            };
            let mut ranges = Vec::with_capacity(entries.len());
            let zones = entries
                .iter()
                .filter(|file| !file.rows.is_empty())
                .map(|file| {
                    ranges.push(file.rows.clone());
                    let entry = &file.entry;
                    let min = entry.min_key.and_then(cast_bound);
                    let max = entry.max_key.and_then(cast_bound);
                    (min.is_some() || max.is_some()).then_some(ZoneStats {
                        // Manifest bounds can enclose deleted values.
                        is_exact: false,
                        min,
                        max,
                        null_count: None,
                        nan_count: (!key_dtype.is_float()).then_some(0),
                    })
                })
                .collect::<Vec<_>>();
            let bounds = ZoneBounds::Ragged(ranges.into());
            let facts = ZoneFacts::column(bounds, input, zones)?;
            Ok(Some(ProofColumn::Facts(Arc::new(facts))))
        })
        .await
    }
}

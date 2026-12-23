//! [`IcebergTable`]: an Iceberg table's data files as one plan node.

use std::ops::Range;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::compile::evidence::{ProofColumn, ZoneFacts};
use scandal::format::{ExpansionRequest, OpeningEvidence, PlanPart, ZoneInputs};
use scandal::plan::{
    AggRequest, BoundFieldExt, ExpansionScope, FieldOrdinal, IoContext, LazyNode, Plan, RowSet,
    ValueBound, ZoneBounds,
};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::IcebergDataFile;

/// An Iceberg table of the data files its manifests list, all of type `dtype`.
///
/// It answers from the manifests alone: whole-table aggregates combine the files', and its
/// zones are its files, each answered from its manifest bounds.
/// Its rows are one domain, each file at the prefix sum of the manifests' record counts, and a
/// host addresses them through [`LazyNode::expand_parts`] or [`LazyNode::locate_rows`]: its files stay its own.
/// Expanding it prunes files in a single vectorized table-level manifest pass (like
/// [`crate::IcebergSnapshotNode`]) so manifest-pruned files cost no reads (neither their footers
/// nor their deletes), and expands surviving files through their own formats with their own deletes.
#[derive(Debug)]
pub struct IcebergTable {
    dtype: DType,
    row_count: u64,
    entries: Arc<[Arc<IcebergDataFile>]>,
    file_ranges: Arc<[Range<u64>]>,
    files: Arc<Plan>,
    live_rows: Option<u64>,
}

impl IcebergTable {
    /// The table of type `dtype` holding `files`, in scan order.
    pub fn try_new(dtype: DType, files: Vec<Arc<IcebergDataFile>>) -> VortexResult<Self> {
        let mut live_rows = Some(0_u64);
        let mut row_count = 0_u64;
        let mut file_ranges = Vec::with_capacity(files.len());
        let children: Vec<Arc<Plan>> = files
            .iter()
            .map(|file| {
                let rows = file.row_count();
                let start = row_count;
                row_count = start
                    .checked_add(rows)
                    .ok_or_else(|| vortex_err!("Iceberg table physical row count overflow"))?;
                file_ranges.push(start..row_count);
                live_rows = live_rows
                    .filter(|_| !file.has_deletes())
                    .and_then(|acc| acc.checked_add(rows));
                Ok(Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>)))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let plan = Plan::try_from_partitions(dtype.clone(), children)?;
        Ok(Self {
            dtype,
            row_count,
            entries: files.into(),
            file_ranges: file_ranges.into(),
            files: plan,
            live_rows,
        })
    }

    /// Runs a single vectorized table-level manifest pruning pass across all files,
    /// returning surviving row ranges in table coordinates.
    async fn prune_manifests(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<RowSet>> {
        if self.entries.is_empty()
            || !request.allows_open_pruning()
            || request.open_conjuncts().is_empty()
        {
            return Ok(None);
        }
        let kept = OpeningEvidence::new(self.row_count, &self.dtype, None, self, request.session())
            .prune(request, io)
            .await?;
        request.record_pruned(kept.static_zones, kept.dynamic_zones);
        Ok(Some(RowSet::from_ranges(kept.windows)))
    }

    /// The table's data files expanded for `request` in parts, one per file at the prefix sums
    /// of the manifests' record counts: a file the manifest prunes is an empty part, never
    /// opened, and the rest expand through their own formats with their own deletes.
    async fn parts(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Vec<PlanPart>> {
        let width = io.admission_width(Some(request));
        let Some(live) = self.prune_manifests(request, io).await? else {
            return self.files.expand_parts(request, io, width).await;
        };
        let has_dynamic = request.has_open_dynamic_conjuncts()
            || !request.requirements().dynamic_zone_cols.is_empty();
        let children: Vec<Arc<Plan>> = self
            .entries
            .iter()
            .zip(self.file_ranges.iter())
            .map(|(file, range)| {
                if !range.is_empty() && !live.overlaps_range(range.clone()) {
                    Arc::new(Plan::Lazy(Arc::new(PrunedFilePart {
                        row_count: range.end - range.start,
                        dtype: self.dtype.clone(),
                    })))
                } else if has_dynamic {
                    Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>))
                } else {
                    Arc::new(Plan::Lazy(Arc::new(ManifestCheckedFile(Arc::clone(file)))))
                }
            })
            .collect();
        let staged = Plan::try_from_partitions(self.dtype.clone(), children)?;
        staged.expand_parts(request, io, width).await
    }

    async fn plan(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let Some(live) = self.prune_manifests(request, io).await? else {
            return Ok(Arc::clone(&self.files));
        };
        // Keep surviving files eligible for per-file manifest pruning whenever dynamic
        // filters (TopK / join cutoffs) may tighten after table-level expansion.
        let has_dynamic = request.has_open_dynamic_conjuncts()
            || !request.requirements().dynamic_zone_cols.is_empty();
        let surviving: Vec<Arc<Plan>> = self
            .entries
            .iter()
            .zip(self.file_ranges.iter())
            .filter(|(_, range)| range.is_empty() || live.overlaps_range((*range).clone()))
            .map(|(file, _)| {
                if has_dynamic {
                    Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>))
                } else {
                    Arc::new(Plan::Lazy(Arc::new(ManifestCheckedFile(Arc::clone(file)))))
                }
            })
            .collect();
        Plan::try_from_partitions(self.dtype.clone(), surviving)
    }
}

impl ZoneInputs for IcebergTable {
    type Descriptor = FieldOrdinal;

    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<FieldOrdinal>> {
        let Some(field) = input.physical_field(&self.dtype) else {
            return Ok(None);
        };
        let has_any = self
            .entries
            .iter()
            .any(|file| file.manifest_column_stats(field).is_some());
        Ok(has_any.then_some(field))
    }

    async fn column(
        &self,
        input: &BoundExpression,
        &field: &FieldOrdinal,
        _demand: &scandal::format::ZoneDemand<'_>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<ProofColumn>> {
        let entries = Arc::clone(&self.entries);
        let file_ranges = Arc::clone(&self.file_ranges);
        let input = input.clone();
        io.compute(move |_| {
            let mut ranges = Vec::with_capacity(entries.len());
            let mut zones = Vec::with_capacity(entries.len());
            for (file, range) in entries.iter().zip(file_ranges.iter()) {
                if range.is_empty() {
                    continue;
                }
                ranges.push(range.clone());
                zones.push(file.manifest_column_stats(field).cloned());
            }
            let bounds = ZoneBounds::Ragged(ranges.into());
            let facts = ZoneFacts::column(bounds, input, zones)?;
            Ok(Some(ProofColumn::Facts(Arc::new(facts))))
        })
        .await
    }
}

/// Wrapper for a surviving [`IcebergDataFile`] whose manifest bounds were already
/// evaluated by [`IcebergTable`]'s batched table-level pass.
#[derive(Debug)]
struct ManifestCheckedFile(Arc<IcebergDataFile>);

impl LazyNode for ManifestCheckedFile {
    fn is_reusable_metadata(&self) -> bool {
        self.0.is_reusable_metadata()
    }

    fn accepts_root_deletes(&self) -> bool {
        self.0.accepts_root_deletes()
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        self.0.row_domain()
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.0.exact_summary_with_budget(request, max_summaries)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.0.value_bound_with_budget(request, max_summaries)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.0.exact_summary(request)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.0.value_bound(request)
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        self.0.has_membership_index(column)
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.has_open_dynamic_conjuncts() {
            self.0.expand(request, io)
        } else {
            self.0.expand_after_manifest(request, io).boxed()
        }
    }
}

/// Placeholder for a manifest-pruned file during [`IcebergTable::expand_parts`]
/// that preserves its exact physical row range while expanding to [`Plan::Empty`] at zero I/O.
#[derive(Debug)]
struct PrunedFilePart {
    row_count: u64,
    dtype: DType,
}

impl LazyNode for PrunedFilePart {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let dtype = self.dtype.clone();
        Box::pin(async move { Ok(Arc::new(Plan::Empty { dtype })) })
    }
}

impl LazyNode for IcebergTable {
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Container
    }

    fn is_reusable_metadata(&self) -> bool {
        self.files.require_restartable().is_ok()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        self.files.row_domain()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        // Even a LIMIT 1 scan checks for an empty root. Never reduce all
        // manifest entries to decide whether to start discovering files.
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.live_rows?, None);
        }
        self.files.exact_summary(request)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.files.value_bound(request)
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        self.files.has_membership_index(column)
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(request, io).boxed()
    }

    fn locate_rows(&self, rows: &[u64]) -> Option<Vec<PlanPart>> {
        let Plan::Concat(children) = self.files.as_ref() else {
            return None;
        };
        children.locate_rows(rows).ok()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        Some(self.parts(request, io).boxed())
    }
}

//! `.duckdb` tables as a [`FileFormat`]: opens one named table's catalog entry and plans scans of
//! it, pruning `RowGroup`s with their `BaseStatistics`.
//!
//! One `.duckdb` file holds many tables, so a [`DuckDbFormat`] is configured with the table it
//! reads ([`DuckDbFormat::table`]); every file it opens must define that table.

mod summary;
#[cfg(test)]
mod tests;
mod zones;

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator};
use scandal::format::ExpandedFile;
use scandal::format::{ExpansionRequest, FileFormat, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use scandal::io::{ObjectId, ObjectSpec};
use scandal::plan::LazyNode;
use scandal::plan::{AggRequest, IoCx, MetadataRequest, ValueBound, ZoneSource};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::catalog::DuckDbTableMeta;
use crate::deser::MetadataBlockStore;
use crate::lazy::DuckDbOpenOptions;
use crate::plan::{DuckDbDatabase, DuckDbPlanBuilder};
use crate::stats::DuckDbRowGroupEvidence;

/// One named table of `.duckdb` database files.
#[derive(Clone, Debug)]
pub struct DuckDbFormat {
    table: Arc<str>,
    options: DuckDbOpenOptions,
}

impl DuckDbFormat {
    /// Reads table `name` (`"table"` or `"schema.table"`) with the default (local disk) open
    /// options.
    #[must_use]
    pub fn table(name: impl Into<Arc<str>>) -> Self {
        Self {
            table: name.into(),
            options: DuckDbOpenOptions::new(),
        }
    }

    /// Opens files with `options`, such as [`DuckDbOpenOptions::s3`] for object storage.
    #[must_use]
    pub const fn with_open_options(mut self, options: DuckDbOpenOptions) -> Self {
        self.options = options;
        self
    }

    /// The table this format reads.
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table
    }
}

impl FileFormat for DuckDbFormat {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn extension(&self) -> &'static str {
        "duckdb"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let metadata = DuckDbFile::open(object, &self.table, self.options, io).await?;
            Ok(Arc::new(metadata) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// One table of an opened `.duckdb` file: its catalog entry and the metadata blocks read so far.
#[derive(Clone, Debug)]
pub struct DuckDbFile {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    lazy_row_groups: bool,
    live_rows: u64,
    /// Rows across every `RowGroup`, deleted tuples included.
    physical_rows: u64,
    /// Zone answers already computed, shared by clones.
    zone_answers: Arc<ZoneAnswerCache>,
}

impl DuckDbFile {
    /// Reads the catalog of the file `object`, registering it on `io`'s scheduler, and table
    /// `table`'s metadata.
    pub async fn open(
        object: &ObjectSpec,
        table: &str,
        options: DuckDbOpenOptions,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let db = DuckDbDatabase::open_with_options(object, options, io).await?;
        let table = table.to_owned();
        io.compute(move |_| {
            let meta = db.catalog().table(&table).ok_or_else(|| {
                vortex_err!(
                    "DuckDB table {table:?} not found in catalog (available: {:?})",
                    db.catalog()
                        .tables
                        .iter()
                        .map(|t| format!("{}.{}", t.schema_name, t.table_name))
                        .collect::<Vec<_>>()
                )
            })?;
            Ok(Self::new(
                spec,
                Arc::new(meta.clone()),
                Arc::clone(db.metadata_store()),
                options.lazy_row_groups,
            ))
        })
        .await
    }

    /// Metadata for `table` of the file `object`, whose blocks are in `meta_store`;
    /// `lazy_row_groups` defers each `RowGroup`'s column metadata to scan time.
    #[must_use]
    pub fn new(
        object: ObjectSpec,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
        lazy_row_groups: bool,
    ) -> Self {
        let live_rows = table.live_row_count();
        let physical_rows = table.row_groups.iter().map(|rg| rg.tuple_count).sum();
        Self {
            object,
            table,
            meta_store,
            lazy_row_groups,
            live_rows,
            physical_rows,
            zone_answers: Arc::default(),
        }
    }

    /// The table's catalog entry.
    #[must_use]
    pub const fn table(&self) -> &Arc<DuckDbTableMeta> {
        &self.table
    }

    /// The file's metadata blocks.
    #[must_use]
    pub const fn metadata_store(&self) -> &Arc<MetadataBlockStore> {
        &self.meta_store
    }

    /// Whether any `RowGroup` carries committed deletes.
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.table.has_deletes()
    }

    /// The non-empty `RowGroup`s the open-time conjuncts leave, and how many of the pruned ones
    /// only the dynamic conjuncts pruned.
    fn surviving_row_groups(
        &self,
        request: &ExpansionRequest,
        ctx: &mut ExecutionCtx,
    ) -> (Vec<usize>, u64, u64) {
        let mut surviving = Vec::with_capacity(self.table.row_groups.len());
        let mut static_pruned = 0_u64;
        let mut dynamic_pruned = 0_u64;
        for (rg, meta) in self.table.row_groups.iter().enumerate() {
            if meta.tuple_count == 0 {
                continue;
            }
            let evidence = DuckDbRowGroupEvidence::new(
                Arc::clone(&self.table),
                Arc::clone(&self.meta_store),
                rg,
            );
            if !falsifies(request.open_conjuncts(), &evidence, ctx) {
                surviving.push(rg);
            } else if request.has_open_dynamic_conjuncts()
                && !falsifies(request.static_conjuncts(), &evidence, ctx)
            {
                dynamic_pruned += 1;
            } else {
                static_pruned += 1;
            }
        }
        (surviving, static_pruned, dynamic_pruned)
    }
}

/// Whether any of `conjuncts` proves no row of the zone `evidence` describes can match.
fn falsifies(
    conjuncts: &[CompiledConjunct],
    evidence: &DuckDbRowGroupEvidence,
    ctx: &mut ExecutionCtx,
) -> bool {
    let bounds = evidence.zone_bounds();
    conjuncts.iter().any(|conjunct| {
        conjunct.falsify_proof.as_ref().is_some_and(|proof| {
            matches!(
                EvidenceEvaluator::eval_compiled_proof_in_memory(
                    proof, &bounds,
                    |input, agg, dtype| evidence.bind_resident(input, agg, dtype),
                    ctx,
                ),
                Ok(mask) if !mask.is_empty() && mask.value(0)
            )
        })
    })
}

impl LazyNode for DuckDbFile {
    fn is_reusable_metadata(&self) -> bool {
        self.meta_store.reusable()
    }

    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    /// The table's physical rows, deleted tuples included, as its plans and zones address them.
    /// The rows that survive its committed deletes are what `exact_summary` answers for `count`.
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.physical_rows)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Exact(request.clone()))
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Bound(request.clone()))
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let col = MetadataRequest::shared_physical_field(requests, self.dtype())?;
        // Every grain is the `RowGroup`: DuckDB keeps no finer statistics.
        self.zone_answers
            .get_or_answer(requests, grain, || self.answer_zones(col, requests))
    }

    /// Plans the table's surviving `RowGroup`s, each one zone of evidence with its deletes
    /// applied. Neither needs nor tuning change anything: a `RowGroup` is already the unit DuckDB
    /// addresses, orders and keeps statistics for, so every layout a request asks for is the same
    /// plan.
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        Box::pin(async move {
            let object = io.bind_object(&self.object)?;
            let file = self.clone();
            let snapshot = request.clone();
            let planned = io
                .compute(move |ctx| file.plan_for(object, &snapshot, ctx))
                .await?;
            Ok(planned.into_plan(request))
        })
    }
}

impl DuckDbFile {
    /// Plans the file for `request`, with what planning learned.
    fn plan_for(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ExpandedFile> {
        // A table's row groups are not placed in table rows when planned, so deletes from
        // outside the file cannot be sliced; its own deleted tuples are applied as usual.
        if request.deletes().is_some() {
            vortex_bail!("DuckDB tables cannot apply deletes from outside the file");
        }
        let builder = DuckDbPlanBuilder::new(
            object,
            Arc::clone(&self.table),
            Arc::clone(&self.meta_store),
        )
        .with_lazy_row_groups(self.lazy_row_groups);
        if !request.allows_open_pruning() {
            // Row addresses span the whole table, so nothing is pruned at open time.
            return Ok(ExpandedFile::new(builder.build()?)
                .with_file_zones(request, || Arc::new(self.clone())));
        }
        let (surviving, static_zones_pruned, dynamic_zones_pruned) =
            self.surviving_row_groups(request, ctx);
        let plan = ExpandedFile {
            static_zones_pruned,
            dynamic_zones_pruned,
            plan: builder.with_surviving_row_groups(surviving).build()?,
        };
        Ok(plan.with_file_zones(request, || Arc::new(self.clone())))
    }
}

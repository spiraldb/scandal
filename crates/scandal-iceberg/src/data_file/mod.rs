//! [`IcebergDataFile`]: one Iceberg data file as a [`LazyNode`].
//!
//! Iceberg is a table of data files, not a file format. Each data file is stored in some
//! [`FileFormat`] (Parquet, Vortex) that the host passes in, and its manifest entry carries the
//! record count, column bounds and deletes. Answering from the manifest first means a file the
//! manifest prunes costs no reads at all: not its footer, and not its deletes.

mod bounds;
mod deletes;
#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::{ExpansionRequest, FileFormat, FileSchemaPolicy, OpeningEvidence};
use scandal::io::ObjectSpec;
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, FieldOrdinal, IoContext, Plan, RowSet, SchemaEvolution, ValueBound,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use self::bounds::ManifestBounds;
pub use self::deletes::{IcebergDeletes, PuffinDvLocation};
use crate::metadata::NameMapping;

/// What a manifest says about one data file: its record count, column bounds and deletes.
#[derive(Clone, Debug)]
pub struct IcebergManifestEntry {
    row_count: u64,
    columns: FxHashMap<FieldOrdinal, ZoneStats>,
    deletes: Option<IcebergDeletes>,
}

impl IcebergManifestEntry {
    /// A data file of `row_count` records (before deletes), with no bounds or deletes.
    #[must_use]
    pub fn new(row_count: u64) -> Self {
        Self {
            row_count,
            columns: FxHashMap::default(),
            deletes: None,
        }
    }

    /// Adds the manifest's bounds on top-level table column `column`.
    #[must_use]
    pub fn with_column_bounds(mut self, column: FieldOrdinal, stats: ZoneStats) -> Self {
        self.columns.insert(column, stats);
        self
    }

    /// Sets the file's deletes.
    #[must_use]
    pub fn with_deletes(mut self, deletes: IcebergDeletes) -> Self {
        self.deletes = Some(deletes);
        self
    }
}

/// One Iceberg data file: answers from its manifest entry, and plans through its inner format.
#[derive(Debug)]
pub struct IcebergDataFile {
    /// The data file.
    object: ObjectSpec,
    bounds: ManifestBounds,
    deletes: Option<IcebergDeletes>,
    format: Arc<dyn FileFormat>,
    evolution: Option<Arc<SchemaEvolution>>,
    name_mapping: Option<Arc<NameMapping>>,
    /// The inner file's node, opened by the first expansion that survives manifest pruning.
    inner: OnceLock<Arc<dyn LazyNode>>,
    /// The parsed Puffin deletion vector, read by the first scan that needs it.
    deletion_vector: Arc<OnceLock<Arc<RowSet>>>,
    dv_cardinality: Option<u64>,
}

impl IcebergDataFile {
    /// The data file `object` that `entry` describes, stored in `format`, of table type
    /// `table_dtype`. Without [`Self::with_schema_evolution`], resolve IDs before
    /// registration. Each physical name must refer to the same field ID in
    /// the table. File metadata here does not carry an ID-to-name mapping.
    #[must_use]
    pub fn new(
        object: ObjectSpec,
        entry: IcebergManifestEntry,
        table_dtype: DType,
        format: Arc<dyn FileFormat>,
    ) -> Self {
        Self {
            object,
            bounds: ManifestBounds {
                row_count: entry.row_count,
                dtype: table_dtype,
                columns: entry.columns,
            },
            deletes: entry.deletes,
            format,
            evolution: None,
            name_mapping: None,
            inner: OnceLock::new(),
            deletion_vector: Arc::default(),
            dv_cardinality: None,
        }
    }

    /// Resolve physical field IDs and initial defaults after manifest pruning.
    #[must_use]
    pub fn with_schema_evolution(mut self, schema: Arc<SchemaEvolution>) -> Self {
        self.evolution = Some(schema);
        self.inner = OnceLock::new();
        self
    }

    /// Require a lazily loaded Puffin blob to match the delete manifest's record count.
    #[must_use]
    pub fn with_dv_cardinality(mut self, cardinality: u64) -> Self {
        self.dv_cardinality = Some(cardinality);
        if let Some(cache) = Arc::get_mut(&mut self.deletion_vector) {
            cache.take();
        } else {
            // A previously expanded plan can still populate its own cache.
            self.deletion_vector = Arc::default();
        }
        self
    }

    /// Supply explicit aliases for missing physical IDs during schema evolution.
    /// Embedded IDs remain authoritative even when names have been reused.
    #[must_use]
    pub fn with_name_mapping(mut self, mapping: Arc<NameMapping>) -> Self {
        self.name_mapping = Some(mapping);
        self.inner = OnceLock::new();
        self
    }

    pub(crate) fn has_deletes(&self) -> bool {
        self.deletes.is_some()
    }

    pub(crate) fn manifest_column_stats(&self, column: FieldOrdinal) -> Option<&ZoneStats> {
        self.bounds.columns.get(&column)
    }

    pub(crate) fn row_count(&self) -> u64 {
        self.bounds.row_count
    }

    /// Expands this data file after table-level manifest pruning has already
    /// evaluated open-time conjuncts across all files in the table.
    pub(crate) async fn expand_after_manifest(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        match &self.deletes {
            Some(deletes) => self.expand_with_deletes(deletes, request, io).await,
            None => {
                let inner = self.inner(io).await?;
                request.expand_table_file(self.dtype(), &inner, io).await
            }
        }
    }

    /// The inner file's node, opening it through `io` on first use.
    async fn inner(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<dyn LazyNode>> {
        // Cached metadata can outlive the host which opened it.
        io.bind_object(&self.object)?;
        if let Some(inner) = self.inner.get() {
            return Ok(Arc::clone(inner));
        }
        let opened = self.format.open(&self.object, io).await?;
        if let Some(rows) = opened.row_domain().exact_rows()
            && rows != self.bounds.row_count
        {
            vortex_bail!(
                "Iceberg manifest lists {} rows but the {} data file holds {}",
                self.bounds.row_count,
                self.format.name(),
                rows
            );
        }
        let opened = if let Some(schema) = &self.evolution {
            if schema
                .fields()
                .iter()
                .any(|target| target.field_id.is_none())
            {
                vortex_bail!("Iceberg schema evolution requires IDs on all target fields");
            }
            let ids = NameMapping::physical_ids(
                self.name_mapping.as_deref(),
                opened.dtype(),
                opened.field_ids(),
                |id| schema.missing_default(id).is_some(),
            )?;
            FileSchemaPolicy::Evolve(Arc::clone(schema)).project_with_field_ids(
                self.dtype(),
                opened,
                &ids,
            )?
        } else {
            if self.name_mapping.is_some() {
                vortex_bail!("Iceberg name mapping requires a target schema with field IDs");
            }
            // A missing name can be a rename or a field with a non-null initial
            // default. Neither is equivalent to a directory's synthetic NULL.
            if let (DType::Struct(table, _), DType::Struct(file, _)) =
                (self.dtype(), opened.dtype())
                && (table.nfields() != file.nfields()
                    || table.names().iter().any(|name| file.find(name).is_none()))
            {
                vortex_bail!(
                    "Iceberg field IDs must be resolved before scanning files with different names"
                );
            }
            opened
        };
        // A format may return a transient node bound to this scheduler.
        // Only independently bindable metadata can survive the expansion.
        if !opened.is_reusable_metadata() {
            return Ok(opened);
        }
        Ok(Arc::clone(self.inner.get_or_init(|| opened)))
    }

    /// Expands the surviving file through its inner format, which applies the file's deletes
    /// to each chunk it keeps, so the inner format's pruning still applies.
    async fn expand_with_deletes(
        &self,
        deletes: &IcebergDeletes,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let inner = self.inner(io).await?;
        let request = request
            .bind_file_deletes(
                deletes.source(
                    &self.deletion_vector,
                    self.bounds.row_count,
                    self.dv_cardinality,
                ),
                self.bounds.row_count,
                io,
            )
            .await?;
        request.expand_table_file(self.dtype(), &inner, io).await
    }

    /// Whether the manifest's bounds prove the request's open-time conjuncts false for every
    /// row: then the file costs no reads, neither its footer nor its deletes.
    async fn pruned_by_manifest(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<bool> {
        if self.bounds.columns.is_empty() || self.bounds.row_count == 0 {
            return Ok(false);
        }
        let kept = OpeningEvidence::new(
            self.bounds.row_count,
            self.dtype(),
            None,
            &self.bounds,
            request.session(),
        )
        .prune(request, io)
        .await?;
        request.record_pruned(kept.static_zones, kept.dynamic_zones);
        Ok(kept.rows == 0)
    }
}

impl LazyNode for IcebergDataFile {
    fn is_reusable_metadata(&self) -> bool {
        match &self.deletes {
            Some(IcebergDeletes::Positional(source)) => source.is_reusable_metadata(),
            Some(IcebergDeletes::PuffinDv(_)) | None => true,
        }
    }

    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        &self.bounds.dtype
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.bounds.row_count)
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.exact_summary(request)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.value_bound(request)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.bounds.exact_summary(request, self.deletes.is_some())
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.bounds.value_bound(request)
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        self.inner.get().is_some_and(|inner| {
            inner.dtype() == self.dtype() && inner.has_membership_index(column)
        })
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move {
            if self.pruned_by_manifest(request, io).await? {
                return Ok(Arc::new(Plan::Empty {
                    dtype: self.bounds.dtype.clone(),
                }));
            }
            self.expand_after_manifest(request, io).await
        }
        .boxed()
    }
}

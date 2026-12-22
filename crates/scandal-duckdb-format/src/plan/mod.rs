//! Sans-IO DuckDB `.duckdb` format lowering into `scandal::Plan` (`DuckDbDatabase`, `DuckDbPlanBuilder`,
//! `DuckDbFieldSource`, `DuckDbColumnLeaf`, and `DuckDbDeleteSource`).

mod leaf;

pub use self::leaf::{DuckDbColumnLeaf, DuckDbFieldSource};

use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt, stream};
use scandal::format::ExpansionRequest;
use scandal::io::ObjectId;
use scandal::plan::{DeleteSource, FieldMaskExt, IoContext, Plan, PreloadedDeletes, RowSet};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::{DuckDbCatalog, DuckDbTableMeta};
use crate::deser::MetadataBlockStore;
use crate::lazy::{DuckDbLazyRowGroup, DuckDbLazyTable, DuckDbOpenOptions};
use crate::stats::DuckDbRowGroupEvidence;

/// Zero-I/O `DeleteSource` backed by pre-parsed DuckDB `RowVersionManager` delete vectors.
#[derive(Clone, Debug)]
pub struct DuckDbDeleteSource {
    deleted_rows: RowSet,
}

impl DuckDbDeleteSource {
    /// Wraps committed RowGroup-local `deleted_rows` into a `DuckDbDeleteSource`.
    #[must_use]
    pub const fn new(deleted_rows: RowSet) -> Self {
        Self { deleted_rows }
    }
}

impl DeleteSource for DuckDbDeleteSource {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn preloaded(&self) -> PreloadedDeletes<'_> {
        PreloadedDeletes::Excluded(&self.deleted_rows)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let deleted = self.deleted_rows.clone();
        let surviving = surviving.clone();
        Box::pin(io.compute(move |_| Ok(deleted.intersect(&surviving))))
    }
}

#[derive(Clone, Debug)]
pub struct DuckDbDatabase {
    pub(crate) registry: Option<std::sync::Weak<scandal::io::IoScheduler>>,
    object_id: ObjectId,
    catalog: Arc<DuckDbCatalog>,
    meta_store: Arc<MetadataBlockStore>,
    options: DuckDbOpenOptions,
}

impl DuckDbDatabase {
    /// Open with eager column discovery and the default read policy.
    pub async fn open(object_id: ObjectId, io: &mut IoContext<'_>) -> VortexResult<Self> {
        Self::open_with_options(object_id, DuckDbOpenOptions::new(), io).await
    }

    /// Opens a `.duckdb` database synchronously from an in-memory [`Bytes`] image (zero I/O, zero syscalls).
    pub fn from_bytes(object_id: ObjectId, file_bytes: &Bytes) -> VortexResult<Self> {
        crate::discovery::from_image(object_id, file_bytes, DuckDbOpenOptions::new(), None)
    }

    pub(crate) fn from_raw_parts(
        object_id: ObjectId,
        catalog: Arc<DuckDbCatalog>,
        meta_store: Arc<MetadataBlockStore>,
        options: DuckDbOpenOptions,
    ) -> Self {
        Self {
            object_id,
            registry: None,
            catalog,
            meta_store,
            options,
        }
    }

    // In-memory images have a caller-supplied object id. An I/O open
    // already knows the unique registry in which that id was allocated.
    pub(crate) fn table_on(
        &self,
        table_name: &str,
        scheduler: &Arc<scandal::io::IoScheduler>,
    ) -> VortexResult<&DuckDbTableMeta> {
        vortex_ensure!(
            self.registry
                .as_ref()
                .is_none_or(|id| id.ptr_eq(&Arc::downgrade(scheduler))),
            "DuckDB object belongs to another I/O scheduler"
        );
        self.catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))
    }

    /// Returns the parsed [`DuckDbCatalog`].
    #[inline]
    #[must_use]
    pub fn catalog(&self) -> &DuckDbCatalog {
        &self.catalog
    }

    /// Returns the `ObjectId` registered for this database file.
    #[inline]
    #[must_use]
    pub const fn object_id(&self) -> ObjectId {
        self.object_id
    }

    /// Returns a reference to the [`MetadataBlockStore`].
    #[inline]
    #[must_use]
    pub fn metadata_store(&self) -> &Arc<MetadataBlockStore> {
        &self.meta_store
    }

    /// Consume a single-table open without copying its directory.
    pub(crate) fn into_table(
        self,
    ) -> VortexResult<(Arc<DuckDbTableMeta>, Arc<MetadataBlockStore>)> {
        let mut catalog = Arc::unwrap_or_clone(self.catalog);
        vortex_ensure!(catalog.tables.len() == 1, "expected a single DuckDB table");
        Ok((Arc::new(catalog.tables.swap_remove(0)), self.meta_store))
    }

    /// Builds a [`DuckDbPlanBuilder`] for `table_name` (`"table"` or `"schema.table"`).
    pub fn table_builder(&self, table_name: &str) -> VortexResult<DuckDbPlanBuilder> {
        let tbl = self
            .catalog
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        Ok(DuckDbPlanBuilder::new(
            self.object_id,
            Arc::new(tbl.clone()),
            Arc::clone(&self.meta_store),
        )
        .with_lazy_row_groups(self.options.lazy_row_groups))
    }

    /// Lowers `table_name` directly into a `scandal::Plan`.
    pub fn table_plan(&self, table_name: &str) -> VortexResult<Arc<Plan>> {
        self.table_builder(table_name)?.build()
    }
}

/// Builder lowering a [`DuckDbTableMeta`] into `Plan::Concat` -> optional deletes -> zones -> optional lazy fields.
#[derive(Clone, Debug)]
pub struct DuckDbPlanBuilder {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    lazy_row_groups: bool,
}

impl DuckDbPlanBuilder {
    /// Creates a new `DuckDbPlanBuilder`.
    #[must_use]
    pub const fn new(
        object_id: ObjectId,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
    ) -> Self {
        Self {
            object_id,
            table,
            meta_store,
            lazy_row_groups: false,
        }
    }

    /// Defer field resolution until after row-group evidence and deletes.
    #[must_use]
    pub const fn with_lazy_row_groups(mut self, lazy: bool) -> Self {
        self.lazy_row_groups = lazy;
        self
    }

    /// Constructs an unopened `Plan::Lazy(DuckDbLazyTable)` (`0` S3 GETs until `Scan` expands it).
    #[must_use]
    pub fn lazy_table(
        object_id: ObjectId,
        table_name: impl Into<String>,
        dtype: DType,
        row_count: u64,
        options: DuckDbOpenOptions,
    ) -> Arc<Plan> {
        DuckDbLazyTable::new(object_id, table_name, dtype, row_count, options).into_plan()
    }

    /// Returns the table metadata.
    #[inline]
    #[must_use]
    pub fn table_meta(&self) -> &DuckDbTableMeta {
        &self.table
    }

    /// Ordered, positional and schema-adapted callers traverse fields
    /// synchronously. Resolve their inputs before publishing the layout.
    pub(crate) async fn expand(
        mut self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        if self.lazy_row_groups && request.requires_field_sources() {
            let snapshot = request.clone();
            let dtype = self.table.struct_dtype.clone();
            let columns: Arc<[usize]> = io
                .compute(move |_| {
                    let demand = snapshot.demand_for(&dtype);
                    let mut fields = demand.field_masks().resolve_struct_indices(&dtype);
                    if let Some(order) = snapshot.requirements().ordered
                        && !fields.contains(&order.column.0)
                    {
                        fields.push(order.column.0);
                    }
                    Ok(fields.into())
                })
                .await?;
            self.lazy_row_groups = false;
            let width = io.admission_width(Some(request));
            let groups = (0..self.table.row_groups.len())
                .filter(|&i| self.table.row_groups[i].tuple_count > 0);
            stream::iter(groups)
                .map(|rg| {
                    let scope = io.child_scope();
                    let table = &self.table;
                    let store = &self.meta_store;
                    let object = self.object_id;
                    let columns = Arc::clone(&columns);
                    async move {
                        let mut session = scope.session();
                        table
                            .resolve_columns(
                                store,
                                object,
                                rg,
                                columns,
                                &mut IoContext::new(&scope, &mut session),
                            )
                            .await
                    }
                })
                .buffer_unordered(width)
                .try_collect::<()>()
                .await?;
        }
        io.compute(move |_| self.build()).await
    }

    /// Lowers the DuckDB table into a concrete [`scandal::Plan`].
    pub fn build(&self) -> VortexResult<Arc<Plan>> {
        let mut children = Vec::with_capacity(self.table.row_groups.len());
        for (rg_idx, group) in self.table.row_groups.iter().enumerate() {
            if group.tuple_count == 0 {
                continue;
            }
            let rg_plan = if self.lazy_row_groups {
                Arc::new(Plan::Lazy(Arc::new(DuckDbLazyRowGroup::new(
                    self.object_id,
                    Arc::clone(&self.table),
                    Arc::clone(&self.meta_store),
                    rg_idx,
                ))))
            } else {
                build_row_group_fields(self.object_id, &self.table, &self.meta_store, rg_idx)
            };
            children.push(self.wrap_row_group(rg_idx, rg_plan));
        }

        if children.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.table.struct_dtype.clone(),
            }));
        }
        if children.len() == 1 {
            return Ok(children.remove(0));
        }

        Plan::try_from_partitions(self.table.struct_dtype.clone(), children)
    }

    fn wrap_row_group(&self, rg_idx: usize, fields: Arc<Plan>) -> Arc<Plan> {
        let rg = &self.table.row_groups[rg_idx];
        let evidence = DuckDbRowGroupEvidence::new(
            Arc::clone(&self.table),
            Arc::clone(&self.meta_store),
            rg_idx,
        )
        .with_object_id(self.object_id);
        let zoned_plan = Arc::new(Plan::zoned(fields, Arc::new(evidence)));

        if let Some(ref deleted) = rg.deleted_rows {
            Arc::new(Plan::Deleted {
                data: zoned_plan,
                deletes: Arc::new(DuckDbDeleteSource::new(deleted.clone())),
            })
        } else {
            zoned_plan
        }
    }
}

pub(crate) fn build_row_group_fields(
    object_id: ObjectId,
    table: &Arc<DuckDbTableMeta>,
    meta_store: &Arc<MetadataBlockStore>,
    rg_idx: usize,
) -> Arc<Plan> {
    let rg = &table.row_groups[rg_idx];
    let rg_rows = rg.tuple_count;

    let field_source =
        DuckDbFieldSource::new(object_id, Arc::clone(table), Arc::clone(meta_store), rg_idx);
    Arc::new(Plan::Struct {
        row_count: rg_rows,
        fields: Arc::new(field_source),
    })
}

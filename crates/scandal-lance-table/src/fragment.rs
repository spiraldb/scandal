//! Files in a fragment are vertical slices of one physical row domain.
//! Resolve field ownership by ID, since names and column positions can change.

use hashbrown::HashMap;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use lance_core::cache::LanceCache;
use lance_core::datatypes::{Field, Schema};
use lance_file::version::ConcreteFileVersion;
use lance_table::format::{DataFile, Fragment};
use scandal::RowDomain;
use scandal::format::ExpansionRequest;
use scandal::io::{ObjectId, ObjectSpec};
use scandal::plan::{
    AsyncLeafNode, ConstantLeaf, FieldMaskExt, FieldSource, IoContext, LazyNode, Plan, RowSet,
};
use scandal_lance_file::{DEFAULT_LANCE_CACHE_BYTES, LanceFile, LanceFormat};
use tokio::sync::OnceCell;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, FieldMask, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::deletes::DeletesSpec;
use crate::validate_path;

#[derive(Debug)]
struct File {
    object: ObjectSpec,
    data: DataFile,
    version: ConcreteFileVersion,
    opened: OnceLock<Arc<LanceFile>>,
    ordinals: Vec<usize>,
    schema: Arc<Schema>,
    table_dtype: DType,
    rows: u64,
}

#[derive(Debug)]
pub(super) struct FragmentNode {
    fields: Arc<FragmentFields>,
    deletes: Option<DeletesSpec>,
}

impl FragmentNode {
    // Structural V2 files can list only leaf IDs. The entire logical field must
    // come from a single physical file. Let its version-specific projection
    // validate the complete field, including packed or omitted parent columns.
    fn owner(field: &Field, owners: &HashMap<i32, usize>) -> VortexResult<Option<usize>> {
        let mut owner = owners.get(&field.id).copied();
        for child in &field.children {
            if let Some(file) = Self::owner(child, owners)? {
                vortex_ensure!(
                    owner.is_none_or(|id| id == file),
                    "Lance field {} spans multiple files",
                    field.name
                );
                owner = Some(file);
            }
        }
        Ok(owner)
    }

    pub(super) fn plan(
        fragment: &Fragment,
        schema: &Arc<Schema>,
        dtype: &DType,
        resolve: &impl Fn(&str, Option<u64>) -> VortexResult<ObjectSpec>,
    ) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            fragment.overlays.is_empty(),
            "Lance overlay files unsupported"
        );
        let rows = fragment
            .physical_rows
            .ok_or_else(|| vortex_err!("missing Lance fragment extent"))? as u64;
        let mut owners = HashMap::new();
        let mut files = Vec::new();
        for data in &fragment.files {
            vortex_ensure!(
                data.base_id.is_none(),
                "external Lance data base unsupported"
            );
            vortex_ensure!(
                data.column_indices.len() >= data.fields.len() && !data.column_indices.is_empty(),
                "expected V2 Lance data file with column indices"
            );
            let version = data
                .file_version()
                .map_err(|e| vortex_err!("invalid Lance file version: {e}"))?;
            vortex_ensure!(
                version != ConcreteFileVersion::V1,
                "unsupported Lance V1 data file"
            );
            validate_path(&data.path)?;
            for &id in data.fields.iter().filter(|&&id| id >= 0) {
                vortex_ensure!(
                    owners.insert(id, files.len()).is_none(),
                    "duplicate Lance field {id}"
                );
            }
            let size = data.file_size_bytes.get().map(|size| size.get());
            let object = resolve(&format!("data/{}", data.path), size)?;
            files.push(File {
                object,
                data: data.clone(),
                version,
                opened: OnceLock::new(),
                ordinals: Vec::new(),
                schema: Arc::clone(schema),
                table_dtype: dtype.clone(),
                rows,
            });
        }
        let mut locations = Vec::with_capacity(schema.fields.len());
        for (index, field) in schema.fields.iter().enumerate() {
            let location = Self::owner(field, &owners)?.map(|owner| {
                let ordinals = &mut files[owner].ordinals;
                let local = ordinals.len();
                ordinals.push(index);
                (owner, local)
            });
            locations.push(location);
        }
        let fields = Arc::new(FragmentFields {
            schema: Arc::clone(schema),
            rows,
            dtype: dtype.clone(),
            files: files.into_iter().map(Arc::new).collect(),
            locations,
        });
        let deletes = fragment
            .deletion_file
            .as_ref()
            .map(|file| DeletesSpec::new(fragment.id, file, rows, resolve))
            .transpose()?;
        Ok(Arc::new(Plan::Lazy(Arc::new(Self { fields, deletes }))))
    }
}

impl LazyNode for FragmentNode {
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &self.fields.dtype
    }
    fn field_ids(&self) -> Option<Vec<Option<i32>>> {
        Some(
            self.fields
                .schema
                .fields
                .iter()
                .map(|field| Some(field.id))
                .collect(),
        )
    }
    fn row_domain(&self) -> RowDomain {
        RowDomain::Exact(self.fields.rows)
    }
    fn metadata_query(
        &self,
        request: &scandal::plan::MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        if max_summaries == Some(0) {
            return None;
        }
        let scandal::plan::MetadataRequest::Exact(agg) = request else {
            return None;
        };
        (self.deletes.is_none() && agg.is_row_count())
            .then(|| agg.try_satisfy_from_zone_stats(None, self.fields.rows, None))
            .flatten()
    }
    fn proves_all_rows_visible(&self) -> bool {
        self.deletes.is_none()
    }
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let demand = request.demand_for(&self.fields.dtype);
            let mut bound_owners = Vec::new();
            let mut object_ids = Vec::new();
            for field_idx in demand
                .field_masks()
                .resolve_struct_indices(&self.fields.dtype)
            {
                if let Some((owner, _)) = self.fields.locations.get(field_idx).copied().flatten()
                    && !bound_owners.contains(&owner)
                {
                    bound_owners.push(owner);
                    if let Ok(id) = io.bind_object(&self.fields.files[owner].object) {
                        object_ids.push(id);
                    }
                }
            }
            let cache = if io
                .scheduler()
                .budget()
                .is_none_or(|b| b.allows_file_retention())
            {
                LanceCache::with_capacity(DEFAULT_LANCE_CACHE_BYTES)
            } else {
                LanceCache::no_cache()
            };
            let data = Arc::new(Plan::Struct {
                row_count: self.fields.rows,
                fields: Arc::new(BoundFields {
                    layout: Arc::clone(&self.fields),
                    openings: self
                        .fields
                        .files
                        .iter()
                        .map(|_| Arc::new(OnceCell::new()))
                        .collect(),
                    columns: (0..self.fields.locations.len())
                        .map(|_| Arc::new(OnceCell::new()))
                        .collect(),
                    object_ids,
                    cache,
                }),
            });
            Ok(match &self.deletes {
                Some(deletes) => Arc::new(Plan::deleted(data, deletes.bind())),
                None => data,
            })
        })
    }
}

#[derive(Debug)]
struct FragmentFields {
    schema: Arc<Schema>,
    rows: u64,
    dtype: DType,
    files: Vec<Arc<File>>,
    locations: Vec<Option<(usize, usize)>>,
}

// A pending open requires its host to drive progress. Share that wait only
// within an expansion, never with scans running on other schedulers.
#[derive(Debug)]
struct BoundFields {
    layout: Arc<FragmentFields>,
    openings: Vec<Arc<OnceCell<Arc<LanceFile>>>>,
    columns: Vec<Arc<OnceCell<Arc<dyn AsyncLeafNode>>>>,
    object_ids: Vec<ObjectId>,
    cache: LanceCache,
}

impl FieldSource for BoundFields {
    fn dtype(&self) -> &DType {
        &self.layout.dtype
    }
    fn object_ids(&self) -> Option<Vec<ObjectId>> {
        (!self.object_ids.is_empty()).then(|| self.object_ids.clone())
    }
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        masks
            .resolve_struct_indices(&self.layout.dtype)
            .into_iter()
            .map(|index| {
                let dtype = self
                    .layout
                    .dtype
                    .as_struct_fields_opt()
                    .and_then(|fields| fields.field_by_index(index))
                    .ok_or_else(|| vortex_err!("invalid Lance field {index}"))?;
                let plan = if let Some((owner, local)) = self.layout.locations[index] {
                    let column_cache =
                        Arc::new(self.cache.with_key_prefix(&format!("file{owner}_f{local}")));
                    Arc::new(Plan::AsyncLeaf(Arc::new(Column {
                        file: Arc::clone(&self.layout.files[owner]),
                        opening: Arc::clone(&self.openings[owner]),
                        bound: Arc::clone(&self.columns[index]),
                        cache: column_cache,
                        local,
                        dtype,
                    })))
                } else {
                    vortex_ensure!(dtype.is_nullable(), "missing required Lance field {index}");
                    ConstantLeaf::null(dtype, self.layout.rows).into_plan()
                };
                Ok((index, plan))
            })
            .collect()
    }
}

impl File {
    fn file_dtype(&self) -> VortexResult<DType> {
        let table_fields = self
            .table_dtype
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("Expected Lance struct"))?;
        if self.ordinals.len() == table_fields.nfields()
            && self
                .ordinals
                .iter()
                .enumerate()
                .all(|(local, &table)| local == table)
        {
            return Ok(self.table_dtype.clone());
        }
        let struct_fields = self
            .ordinals
            .iter()
            .map(|&index| {
                let name = table_fields
                    .field_name(index)
                    .ok_or_else(|| vortex_err!("missing Lance field name {index}"))?;
                let field_dtype = table_fields
                    .field_by_index(index)
                    .ok_or_else(|| vortex_err!("missing Lance field {index}"))?;
                Ok((name.clone(), field_dtype))
            })
            .collect::<VortexResult<StructFields>>()?;
        Ok(DType::Struct(struct_fields, Nullability::NonNullable))
    }

    async fn open(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<LanceFile>> {
        let schema = Schema {
            fields: self
                .ordinals
                .iter()
                .map(|&index| self.schema.fields[index].clone())
                .collect(),
            metadata: self.schema.metadata.clone(),
        };
        let fields = self
            .data
            .fields
            .iter()
            .copied()
            .zip(self.data.column_indices.iter().copied())
            .collect::<Vec<_>>();
        let file_dtype = self.file_dtype()?;
        let retain = io
            .scheduler()
            .budget()
            .is_none_or(|b| b.allows_file_retention());
        let file = LanceFormat
            .open_fragment_file(&self.object, &fields, &schema, Some(file_dtype), io)
            .await?;
        vortex_ensure!(
            file.version() == self.version,
            "Lance footer and manifest versions disagree"
        );
        vortex_ensure!(
            file.row_domain() == RowDomain::Exact(self.rows),
            "Lance file and fragment extents disagree"
        );
        if retain {
            Ok(Arc::clone(self.opened.get_or_init(|| file)))
        } else {
            Ok(file)
        }
    }
}

// Even a file footer is optional until a predicate or projection requests
// rows from this column. Share only immutable metadata across scan scopes.
#[derive(Debug)]
struct Column {
    opening: Arc<OnceCell<Arc<LanceFile>>>,
    bound: Arc<OnceCell<Arc<dyn AsyncLeafNode>>>,
    file: Arc<File>,
    cache: Arc<LanceCache>,
    local: usize,
    dtype: DType,
}

impl Column {
    async fn bind(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<dyn AsyncLeafNode>> {
        let bound = self
            .bound
            .get_or_try_init(|| async {
                let file = match self.file.opened.get() {
                    Some(file) => file,
                    None => self.opening.get_or_try_init(|| self.file.open(io)).await?,
                };
                file.column_with_cache(self.local, Arc::clone(&self.cache), io)
            })
            .await?;
        Ok(Arc::clone(bound))
    }
}

impl AsyncLeafNode for Column {
    fn row_count(&self) -> u64 {
        self.file.rows
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move { self.bind(io).await?.execute(rows, masks, io).await })
    }

    fn supports_decoded_filter(&self) -> bool {
        true
    }
}

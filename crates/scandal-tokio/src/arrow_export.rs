//! Shared Vortex -> Arrow batch export, projection/permutation, zero-column
//! row-count batch, and target-type alignment helpers for Arrow hosts (DataFusion, FFI).

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{ArrowError, DataType, Field as ArrowField, Schema, SchemaRef};
use parking_lot::Mutex;
use scandal::plan::{ColumnSelection, FieldOrdinal};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

/// Precomputed projection metadata mapping sorted physical scan columns to
/// the caller's requested output schema and column order.
#[derive(Clone, Debug)]
pub struct ArrowProjection {
    pub projected_schema: SchemaRef,
    pub sorted_unique: Vec<usize>,
    pub column_selection: ColumnSelection,
    pub col_perm: Arc<[usize]>,
    pub is_identity_perm: bool,
}

impl ArrowProjection {
    #[must_use]
    pub fn full(table_schema: &Schema) -> Self {
        let sorted_unique: Vec<usize> = (0..table_schema.fields().len()).collect();
        let col_perm: Arc<[usize]> = Arc::from(sorted_unique.as_slice());
        Self {
            projected_schema: Arc::new(table_schema.clone()),
            sorted_unique,
            column_selection: ColumnSelection::all(),
            col_perm,
            is_identity_perm: true,
        }
    }

    pub fn try_new(table_schema: &Schema, projection: &[usize]) -> Result<Self, ArrowError> {
        Self::try_new_with_extra(table_schema, projection, std::iter::empty())
    }

    pub fn try_new_with_extra(
        table_schema: &Schema,
        projection: &[usize],
        extra_fields: impl IntoIterator<Item = ArrowField>,
    ) -> Result<Self, ArrowError> {
        let extra: Vec<ArrowField> = extra_fields.into_iter().collect();
        let mut proj_fields = Vec::with_capacity(projection.len() + extra.len());
        for &idx in projection {
            let field = table_schema.fields().get(idx).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "Projection index {idx} out of bounds for schema with {} fields",
                    table_schema.fields().len()
                ))
            })?;
            proj_fields.push(Arc::clone(field));
        }
        let mut sorted_unique = projection.to_vec();
        sorted_unique.sort_unstable();
        sorted_unique.dedup();
        let mut perm_vec: Vec<usize> = projection
            .iter()
            .map(|idx| sorted_unique.binary_search(idx).unwrap_or(0))
            .collect();
        for (offset, field) in extra.into_iter().enumerate() {
            proj_fields.push(Arc::new(field));
            perm_vec.push(sorted_unique.len() + offset);
        }
        let is_identity_perm = projection.len() == sorted_unique.len()
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let column_selection = ColumnSelection::from_indices(
            sorted_unique.iter().copied().map(FieldOrdinal).collect(),
        );
        let projected_schema = Arc::new(Schema::new_with_metadata(
            proj_fields,
            table_schema.metadata().clone(),
        ));
        Ok(Self {
            projected_schema,
            sorted_unique,
            column_selection,
            col_perm: Arc::from(perm_vec),
            is_identity_perm,
        })
    }
}

/// Builds a zero-column Arrow [`RecordBatch`] preserving `row_count`.
pub fn empty_projection_batch(
    schema: &SchemaRef,
    row_count: usize,
) -> Result<RecordBatch, ArrowError> {
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
}

fn select_columns(
    columns: &[arrow_array::ArrayRef],
    row_count: usize,
    target_schema: &SchemaRef,
    col_perm: &[usize],
) -> Result<RecordBatch, ArrowError> {
    if col_perm.is_empty() {
        return empty_projection_batch(target_schema, row_count);
    }
    let cols = col_perm
        .iter()
        .map(|&idx| {
            columns.get(idx).cloned().ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!("Invalid Arrow projection slot {idx}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
}

/// Checks whether `actual` can be exported directly into an Arrow field with Vortex type `target`.
#[must_use]
pub fn dtype_matches_target(actual: &DType, target: &DType) -> bool {
    if actual == target {
        return true;
    }
    match (actual, target) {
        (DType::Struct(a_fields, _), DType::Struct(t_fields, _)) => {
            a_fields.names() == t_fields.names()
                && a_fields.fields().len() == t_fields.fields().len()
                && a_fields
                    .fields()
                    .zip(t_fields.fields())
                    .all(|(af, tf)| dtype_matches_target(&af, &tf))
        }
        (DType::List(a_elem, _), DType::List(t_elem, _)) => dtype_matches_target(a_elem, t_elem),
        (DType::FixedSizeList(a_elem, a_size, _), DType::FixedSizeList(t_elem, t_size, _)) => {
            a_size == t_size && dtype_matches_target(a_elem, t_elem)
        }
        _ => actual.eq_ignore_nullability(target),
    }
}

/// Builds a target Arrow field aligned to `desired` when compatible with `vx_dt`,
/// descending into nested structs so surviving sibling fields export zero-copy.
#[must_use]
pub fn align_field_to_desired(
    vx_name: &str,
    vx_dt: &DType,
    desired: Option<&ArrowField>,
    session: &VortexSession,
) -> Option<ArrowField> {
    if let Some(desired_field) = desired {
        if session
            .arrow()
            .from_arrow_field(desired_field)
            .is_ok_and(|target_dt| dtype_matches_target(vx_dt, &target_dt))
        {
            return Some(desired_field.clone());
        }
        if let (DType::Struct(vx_sub, vx_null), DataType::Struct(desired_sub)) =
            (vx_dt, desired_field.data_type())
        {
            let mut sub_fields = Vec::with_capacity(vx_sub.nfields());
            for (sub_name, sub_dt) in vx_sub.names().iter().zip(vx_sub.fields()) {
                let desired_child = desired_sub
                    .iter()
                    .find(|f| f.name() == sub_name.as_ref())
                    .map(Arc::as_ref);
                sub_fields.push(Arc::new(align_field_to_desired(
                    sub_name.as_ref(),
                    &sub_dt,
                    desired_child,
                    session,
                )?));
            }
            return Some(
                ArrowField::new_struct(
                    vx_name,
                    sub_fields,
                    desired_field.is_nullable() || vx_null.is_nullable(),
                )
                .with_metadata(desired_field.metadata().clone()),
            );
        }
    }
    session.arrow().to_arrow_field(vx_name, vx_dt).ok()
}

/// Converts a Vortex struct [`ArrayRef`] into an Arrow [`RecordBatch`] in one pass,
/// rejecting null struct rows and optionally permuting output columns.
pub fn array_to_record_batch(
    array: ArrayRef,
    schema: &SchemaRef,
    target_struct_field: Option<&ArrowField>,
    col_perm: Option<&[usize]>,
    export_opts: &ArrowExportOptions,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<RecordBatch> {
    let arrow_arr = array.execute_arrow_with_options(target_struct_field, export_opts, exec_ctx)?;
    let sa = arrow_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| vortex_err!("expected StructArray from vortex_arrow"))?;
    if sa.null_count() != 0 {
        vortex_bail!("cannot export null struct rows as an Arrow record batch");
    }
    match col_perm {
        Some(perm) => {
            select_columns(sa.columns(), sa.len(), schema, perm).map_err(|e| vortex_err!("{e}"))
        }
        None => Ok(RecordBatch::from(sa)),
    }
}

/// Positional Vortex -> Arrow batch exporter with precomputed physical target,
/// column permutation, zero-column row-count handling, and cached aligned fallback.
#[derive(Debug)]
pub struct ArrowBatchExport {
    schema: SchemaRef,
    perm: Arc<[usize]>,
    identity: bool,
    target: Option<(ArrowField, DType)>,
    fallback_target: Mutex<Option<(DType, ArrowField)>>,
}

impl ArrowBatchExport {
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        perm: Arc<[usize]>,
        identity: bool,
        session: &VortexSession,
    ) -> Self {
        let target = Self::physical_target(&schema, &perm, session);
        Self {
            schema,
            perm,
            identity,
            target,
            fallback_target: Mutex::new(None),
        }
    }

    #[must_use]
    pub fn identity(schema: SchemaRef, session: &VortexSession) -> Self {
        let perm: Arc<[usize]> = (0..schema.fields().len()).collect();
        Self::new(schema, perm, true, session)
    }

    #[must_use]
    pub fn from_projection(projection: &ArrowProjection, session: &VortexSession) -> Self {
        Self::new(
            Arc::clone(&projection.projected_schema),
            Arc::clone(&projection.col_perm),
            projection.is_identity_perm,
            session,
        )
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[must_use]
    pub fn cached_fallback_target(&self) -> Option<(DType, ArrowField)> {
        self.fallback_target.lock().clone()
    }

    fn physical_target(
        schema: &SchemaRef,
        perm: &[usize],
        session: &VortexSession,
    ) -> Option<(ArrowField, DType)> {
        if perm.len() != schema.fields().len() {
            return None;
        }
        let mut fields = vec![None; perm.len()];
        let mut count = 0;
        for (field, &slot) in schema.fields().iter().zip(perm) {
            let physical = fields.get_mut(slot)?;
            if physical.get_or_insert_with(|| Arc::clone(field)) != field {
                return None;
            }
            count = count.max(slot + 1);
        }
        let physical = fields.into_iter().take(count).collect::<Option<Vec<_>>>()?;
        let field = ArrowField::new_struct("", physical, false);
        let dtype = session.arrow().from_arrow_field(&field).ok()?;
        Some((field, dtype))
    }

    fn cached_aligned_target(&self, actual: &DType, session: &VortexSession) -> Option<ArrowField> {
        if let Some((cached_dt, cached_field)) = self.fallback_target.lock().as_ref()
            && cached_dt == actual
        {
            return Some(cached_field.clone());
        }
        let sf = actual.as_struct_fields_opt()?;
        let mut aligned = Vec::with_capacity(sf.nfields());
        for (slot, (vx_name, vx_dt)) in sf.names().iter().zip(sf.fields()).enumerate() {
            let desired = self
                .target
                .as_ref()
                .and_then(|(tf, _)| match tf.data_type() {
                    DataType::Struct(fields) => fields
                        .get(slot)
                        .filter(|f| f.name() == vx_name.as_ref())
                        .map(Arc::as_ref),
                    _ => None,
                })
                .or_else(|| self.schema.field_with_name(vx_name.as_ref()).ok());
            aligned.push(Arc::new(align_field_to_desired(
                vx_name.as_ref(),
                &vx_dt,
                desired,
                session,
            )?));
        }
        let built = ArrowField::new_struct("", aligned, actual.is_nullable());
        *self.fallback_target.lock() = Some((actual.clone(), built.clone()));
        Some(built)
    }

    /// Exports `array` to an Arrow [`RecordBatch`] using the fast positional target path
    /// when `array.dtype()` matches, or calls `reconcile(raw, schema, perm, is_identity)`.
    pub fn export_with<E>(
        &self,
        array: ArrayRef,
        opts: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
        map_vortex: impl Fn(VortexError) -> E,
        map_arrow: impl Fn(ArrowError) -> E,
        reconcile: impl FnOnce(RecordBatch, &SchemaRef, &[usize], bool) -> Result<RecordBatch, E>,
    ) -> Result<RecordBatch, E> {
        if self.perm.is_empty() {
            return empty_projection_batch(&self.schema, array.len()).map_err(map_arrow);
        }
        if let Some((field, dtype)) = &self.target
            && dtype_matches_target(array.dtype(), dtype)
        {
            return array_to_record_batch(
                array,
                &self.schema,
                Some(field),
                Some(&self.perm),
                opts,
                ctx,
            )
            .map_err(map_vortex);
        }
        let raw = if array.dtype().is_struct() {
            let aligned = self.cached_aligned_target(array.dtype(), ctx.session());
            array_to_record_batch(array, &self.schema, aligned.as_ref(), None, opts, ctx)
                .map_err(map_vortex)?
        } else {
            let col = array
                .execute_arrow_with_options(None, opts, ctx)
                .map_err(map_vortex)?;
            let field = ArrowField::new("value", col.data_type().clone(), col.is_nullable());
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col])
                .map_err(&map_arrow)?
        };
        reconcile(raw, &self.schema, &self.perm, self.identity)
    }

    /// Exports `array` directly to an Arrow [`RecordBatch`], permuting columns on fallback.
    pub fn export(
        &self,
        array: ArrayRef,
        opts: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RecordBatch> {
        self.export_with(
            array,
            opts,
            ctx,
            |e| e,
            |e| vortex_err!("{e}"),
            |raw, schema, perm, identity| {
                if identity && raw.schema() == *schema {
                    Ok(raw)
                } else {
                    select_columns(raw.columns(), raw.num_rows(), schema, perm)
                        .map_err(|e| vortex_err!("{e}"))
                }
            },
        )
    }
}

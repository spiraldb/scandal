//! Thin `ScanArrayStream -> SendableRecordBatchStream` adapter for DataFusion.
//!
//! Converts Vortex [`ArrayRef`] batches to Arrow [`RecordBatch`]es in one pass using
//! `execute_arrow_with_options` with a positional target and optional column permutation.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{Array, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::RecordBatchStream;
use futures::Stream;
use parking_lot::Mutex;
use scandal_tokio::ScanArrayStream;
use vortex_array::dtype::DType;
use vortex_array::stream::ArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_session::VortexSession;

use super::reconcile_batch;

/// Arrow's target fields are positional. Invert the output permutation once,
/// before export, and apply it to the exported buffers only after conversion.
#[derive(Debug)]
pub(crate) struct RowExport {
    pub(super) schema: SchemaRef,
    perm: Arc<[usize]>,
    identity: bool,
    target: Option<(ArrowField, DType)>,
    /// Cached per-field aligned fallback target for pruned nested structs or
    /// mismatched physical layouts so surviving sibling `VarBin` columns still
    /// export zero-copy to `Utf8View`/`BinaryView` without per-batch casting.
    fallback_target: Mutex<Option<(DType, ArrowField)>>,
}

impl RowExport {
    pub(crate) fn new(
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

    pub(crate) fn identity(schema: SchemaRef, session: &VortexSession) -> Self {
        let perm = (0..schema.fields().len()).collect();
        Self::new(schema, perm, true, session)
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
        {
            let guard = self.fallback_target.lock();
            if let Some((cached_dt, cached_field)) = guard.as_ref()
                && cached_dt == actual
            {
                return Some(cached_field.clone());
            }
        }
        let built = self.build_aligned_target(actual, session)?;
        *self.fallback_target.lock() = Some((actual.clone(), built.clone()));
        Some(built)
    }

    fn build_aligned_target(&self, actual: &DType, session: &VortexSession) -> Option<ArrowField> {
        let sf = actual.as_struct_fields_opt()?;
        let mut aligned_fields = Vec::with_capacity(sf.nfields());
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
            let aligned = align_field_to_desired(vx_name.as_ref(), &vx_dt, desired, session)?;
            aligned_fields.push(Arc::new(aligned));
        }
        Some(ArrowField::new_struct(
            "",
            aligned_fields,
            actual.is_nullable(),
        ))
    }

    pub(crate) fn export(
        &self,
        array: ArrayRef,
        opts: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> DfResult<RecordBatch> {
        if self.perm.is_empty() {
            return RecordBatch::try_new_with_options(
                Arc::clone(&self.schema),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(array.len())),
            )
            .map_err(Into::into);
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
            );
        }
        // Pruned nested structs require placeholder synthesis, and probe layouts
        // may have a different physical field order. Build and cache a per-field
        // aligned Arrow target so surviving sibling VarBin columns still export
        // directly to Utf8View/BinaryView without per-batch arrow_cast::cast.
        let raw = if array.dtype().is_struct() {
            let aligned = self.cached_aligned_target(array.dtype(), ctx.session());
            array_to_record_batch(array, &self.schema, aligned.as_ref(), None, opts, ctx)?
        } else {
            let col = array
                .execute_arrow_with_options(None, opts, ctx)
                .map_err(crate::provider::vortex_to_df_err)?;
            let field = ArrowField::new("value", col.data_type().clone(), col.is_nullable());
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col])?
        };
        reconcile_batch(raw, &self.schema, &self.perm, self.identity)
    }
}

fn align_field_to_desired(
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
                let aligned_child =
                    align_field_to_desired(sub_name.as_ref(), &sub_dt, desired_child, session)?;
                sub_fields.push(Arc::new(aligned_child));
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

/// Checks whether `actual` can be exported directly into an Arrow field with Vortex type `target`.
///
/// Allows `actual.is_nullable() && !target.is_nullable()` because `vortex-arrow` validates
/// `field.is_nullable() || arrow_field.null_count() == 0` on export, returning an error if any
/// null is actually present while exporting all-valid nullable arrays zero-copy.
fn dtype_matches_target(actual: &DType, target: &DType) -> bool {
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

/// Converts a Vortex [`ArrayRef`] into an Arrow [`RecordBatch`] in one pass.
pub fn array_to_record_batch(
    array: ArrayRef,
    schema: &SchemaRef,
    target_struct_field: Option<&ArrowField>,
    col_perm: Option<&[usize]>,
    export_opts: &ArrowExportOptions,
    exec_ctx: &mut ExecutionCtx,
) -> DfResult<RecordBatch> {
    let arrow_arr = array
        .execute_arrow_with_options(target_struct_field, export_opts, exec_ctx)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let sa = arrow_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("expected StructArray from vortex_arrow".to_owned())
        })?;
    // Arrow RecordBatch has no parent validity. Neither projection nor
    // conversion may silently expose the physical children of a null row.
    if sa.null_count() != 0 {
        return Err(DataFusionError::Execution(
            "cannot export null struct rows as an Arrow record batch".into(),
        ));
    }
    let Some(perm) = col_perm else {
        return Ok(RecordBatch::from(sa));
    };
    let cols = perm
        .iter()
        .map(|&idx| {
            sa.columns().get(idx).cloned().ok_or_else(|| {
                DataFusionError::Internal(format!("Invalid Arrow projection slot {idx}"))
            })
        })
        .collect::<DfResult<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(sa.len())),
    )
    .map_err(Into::into)
}

/// How a worker-backed stream maps Vortex batches to Arrow target types.
pub(super) enum ExportTarget {
    /// Positional row projection with optional column permutation.
    Rows(Arc<RowExport>),
    /// Non-row output (e.g. grouped partial or UNNEST) with desired Arrow types
    /// matched positionally against the scan's output `DType` so `VarBinArray`
    /// exports directly as `Utf8View`/`BinaryView` without per-batch casting.
    Aligned(SchemaRef),
}

fn target_field_for_scan_dtype(
    scan_dtype: &DType,
    desired_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<(ArrowField, DType)> {
    let sf = scan_dtype.as_struct_fields_opt()?;
    if sf.nfields() != desired_schema.fields().len() {
        return None;
    }
    let mut fields = Vec::with_capacity(sf.nfields());
    for ((vx_name, vx_dtype), desired) in sf
        .names()
        .iter()
        .zip(sf.fields())
        .zip(desired_schema.fields())
    {
        let desired_nullable = desired.as_ref().clone().with_nullable(true);
        let field = if session
            .arrow()
            .from_arrow_field(&desired_nullable)
            .is_ok_and(|dt| dtype_matches_target(&vx_dtype, &dt))
        {
            ArrowField::new(
                vx_name.as_ref(),
                desired.data_type().clone(),
                desired.is_nullable() || vx_dtype.is_nullable(),
            )
        } else {
            session
                .arrow()
                .to_arrow_field(vx_name.as_ref(), &vx_dtype)
                .ok()?
        };
        fields.push(Arc::new(field));
    }
    let target = ArrowField::new_struct("", fields, false);
    let dtype = session.arrow().from_arrow_field(&target).ok()?;
    Some((target, dtype))
}

/// A caller-provided export context must never replace the worker's
/// decoding context. Only the public adapter owns a separate exporter.
enum ExportMode {
    Target(Option<(ArrowField, DType)>),
    Rows(Arc<RowExport>),
    Explicit {
        ctx: Box<ExecutionCtx>,
        target: Option<Arc<ArrowField>>,
        perm: Option<Vec<usize>>,
    },
}

/// Thin [`RecordBatchStream`] adapter wrapping [`ScanArrayStream`].
pub struct ScandalArrowStream {
    inner: ScanArrayStream,
    schema: SchemaRef,
    mode: ExportMode,
    export_opts: ArrowExportOptions,
}

impl ScandalArrowStream {
    /// Wraps `inner` using `exec_ctx` for Arrow export only.
    #[must_use]
    pub fn new(inner: ScanArrayStream, schema: SchemaRef, exec_ctx: ExecutionCtx) -> Self {
        Self::with_mode(
            inner,
            schema,
            ExportMode::Explicit {
                ctx: Box::new(exec_ctx),
                target: None,
                perm: None,
            },
        )
    }

    pub(super) fn from_worker(
        mut inner: ScanArrayStream,
        schema: SchemaRef,
        target: ExportTarget,
    ) -> Self {
        let mode = match target {
            ExportTarget::Rows(rows) => ExportMode::Rows(rows),
            ExportTarget::Aligned(desired) => {
                let scan_dtype = inner.dtype().clone();
                let target = target_field_for_scan_dtype(
                    &scan_dtype,
                    &desired,
                    inner.execution_ctx().session(),
                );
                ExportMode::Target(target)
            }
        };
        Self::with_mode(inner, schema, mode)
    }

    fn with_mode(inner: ScanArrayStream, schema: SchemaRef, mode: ExportMode) -> Self {
        Self {
            inner,
            schema,
            mode,
            export_opts: ArrowExportOptions::default().with(CompactBuffers(false)),
        }
    }

    /// Sets the positional target struct field for export.
    #[must_use]
    pub fn with_target_struct_field(mut self, field: Arc<ArrowField>) -> Self {
        if let ExportMode::Explicit { target, .. } = &mut self.mode {
            *target = Some(field);
        }
        self
    }

    /// Sets a column permutation to reorder output columns to match `schema`.
    #[must_use]
    pub fn with_col_perm(mut self, columns: Vec<usize>) -> Self {
        if let ExportMode::Explicit { perm, .. } = &mut self.mode {
            *perm = Some(columns);
        }
        self
    }

    /// Samples scan resource use and shared scheduler demand for diagnostics.
    #[must_use]
    pub fn resource_snapshot(&self) -> scandal::operator::scan::ScanResourceSnapshot {
        self.inner.resource_snapshot()
    }

    /// Returns a snapshot of scan-wide telemetry.
    #[must_use]
    pub fn telemetry(&self) -> scandal::host::HostScanTelemetry {
        self.inner.telemetry()
    }

    /// Returns a snapshot of [`scandal_tokio::IoPumpMetrics`].
    #[must_use]
    pub fn pump_metrics(&self) -> scandal_tokio::IoPumpMetrics {
        self.inner.pump_metrics()
    }
}

impl Stream for ScandalArrowStream {
    type Item = DfResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(e))) => {
                Poll::Ready(Some(Err(DataFusionError::External(Box::new(e)))))
            }
            Poll::Ready(Some(Ok(arr))) => {
                let res = match &mut this.mode {
                    ExportMode::Target(target) => {
                        let target_field = target
                            .as_ref()
                            .filter(|(_, dt)| dtype_matches_target(arr.dtype(), dt))
                            .map(|(f, _)| f);
                        array_to_record_batch(
                            arr,
                            &this.schema,
                            target_field,
                            None,
                            &this.export_opts,
                            this.inner.execution_ctx(),
                        )
                    }
                    ExportMode::Rows(rows) => {
                        rows.export(arr, &this.export_opts, this.inner.execution_ctx())
                    }
                    ExportMode::Explicit { ctx, target, perm } => array_to_record_batch(
                        arr,
                        &this.schema,
                        target.as_deref(),
                        perm.as_deref(),
                        &this.export_opts,
                        ctx,
                    ),
                };
                Poll::Ready(Some(res))
            }
        }
    }
}

impl RecordBatchStream for ScandalArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Fields;
    use vortex_array::arrays::{PrimitiveArray, StructArray as VxStructArray, VarBinArray};
    use vortex_array::dtype::FieldNames;
    use vortex_array::validity::Validity;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::Buffer;

    #[test]
    fn row_export_nullable_all_valid_to_non_nullable_and_rejects_actual_nulls()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = crate::default_scandal_session();
        let schema = Arc::new(Schema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("name", DataType::Utf8View, false),
        ]));
        let export = RowExport::identity(Arc::clone(&schema), &session);
        let opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let mut ctx = session.create_execution_ctx();

        // Nullable Vortex arrays with zero actual nulls export directly to non-nullable Arrow
        // schema (including VarBin -> Utf8View) on the fast path.
        let ids_valid =
            PrimitiveArray::new(Buffer::from_iter([1_i64, 2, 3]), Validity::AllValid).into_array();
        let names_valid = VarBinArray::from_iter(
            [Some("alpha"), Some("beta"), Some("gamma")],
            DType::Utf8(vortex_array::dtype::Nullability::Nullable),
        )
        .into_array();
        let batch_valid = VxStructArray::try_new(
            FieldNames::from(["id", "name"]),
            vec![ids_valid, names_valid],
            3,
            Validity::NonNullable,
        )?
        .into_array();
        let exported = export.export(batch_valid, &opts, &mut ctx)?;
        assert_eq!(exported.schema(), schema);
        assert_eq!(exported.column(1).data_type(), &DataType::Utf8View);
        assert_eq!(exported.num_rows(), 3);

        // A nullable Vortex array containing an actual null MUST fail export to a non-nullable field.
        let ids_null = PrimitiveArray::from_option_iter([Some(1_i64), None, Some(3)]).into_array();
        let names_valid2 = VarBinArray::from_iter(
            [Some("a"), Some("b"), Some("c")],
            DType::Utf8(vortex_array::dtype::Nullability::Nullable),
        )
        .into_array();
        let batch_with_null = VxStructArray::try_new(
            FieldNames::from(["id", "name"]),
            vec![ids_null, names_valid2],
            3,
            Validity::NonNullable,
        )?
        .into_array();
        assert!(
            export.export(batch_with_null, &opts, &mut ctx).is_err(),
            "must reject actual null in non-nullable Arrow field"
        );
        Ok(())
    }

    #[test]
    fn row_export_pruned_nested_struct_preserves_sibling_utf8view_target()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = crate::default_scandal_session();
        let nested_fields = Fields::from(vec![
            ArrowField::new("keep", DataType::Utf8View, true),
            ArrowField::new("pruned", DataType::Int64, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            ArrowField::new("label", DataType::Utf8View, false),
            ArrowField::new("meta", DataType::Struct(nested_fields), false),
        ]));
        let export = RowExport::identity(Arc::clone(&schema), &session);
        let opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let mut ctx = session.create_execution_ctx();

        // Physical batch only contains `meta.keep` (pruned `meta.pruned`), with VarBin strings.
        let label = VarBinArray::from_iter(
            [Some("x"), Some("y")],
            DType::Utf8(vortex_array::dtype::Nullability::NonNullable),
        )
        .into_array();
        let meta_keep = VarBinArray::from_iter(
            [Some("k1"), Some("k2")],
            DType::Utf8(vortex_array::dtype::Nullability::Nullable),
        )
        .into_array();
        let meta = VxStructArray::try_new(
            FieldNames::from(["keep"]),
            vec![meta_keep],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let root_batch = VxStructArray::try_new(
            FieldNames::from(["label", "meta"]),
            vec![label, meta],
            2,
            Validity::NonNullable,
        )?
        .into_array();

        let exported = export.export(root_batch, &opts, &mut ctx)?;
        assert_eq!(exported.schema(), schema);
        assert_eq!(exported.column(0).data_type(), &DataType::Utf8View);
        let cached = export.fallback_target.lock();
        let (_, cached_field) = cached.as_ref().ok_or("expected cached fallback target")?;
        let DataType::Struct(fields) = cached_field.data_type() else {
            return Err("expected struct fallback target".into());
        };
        assert_eq!(fields[0].data_type(), &DataType::Utf8View);
        let DataType::Struct(meta_fields) = fields[1].data_type() else {
            return Err("expected nested struct fallback target".into());
        };
        assert_eq!(meta_fields[0].data_type(), &DataType::Utf8View);
        Ok(())
    }
}

//! Thin `ScanArrayStream -> SendableRecordBatchStream` adapter for DataFusion.
//!
//! Delegates Vortex -> Arrow batch export, positional target alignment, and column
//! permutation to [`scandal_tokio::arrow_export`], adding DataFusion's schema
//! reconciliation fallback and [`RecordBatchStream`] implementation.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::{Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::RecordBatchStream;
use futures::Stream;
use scandal_tokio::ScanArrayStream;
use scandal_tokio::arrow_export::{ArrowBatchExport, dtype_matches_target};
use vortex_array::dtype::DType;
use vortex_array::stream::ArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers};
use vortex_session::VortexSession;

use super::reconcile_batch;

/// DataFusion wrapper over [`ArrowBatchExport`] adding placeholder synthesis and
/// cast reconciliation on mismatched physical schemas.
#[derive(Debug)]
pub(crate) struct RowExport {
    inner: ArrowBatchExport,
}

impl RowExport {
    pub(crate) fn new(
        schema: SchemaRef,
        perm: Arc<[usize]>,
        identity: bool,
        session: &VortexSession,
    ) -> Self {
        Self {
            inner: ArrowBatchExport::new(schema, perm, identity, session),
        }
    }

    pub(crate) fn identity(schema: SchemaRef, session: &VortexSession) -> Self {
        Self {
            inner: ArrowBatchExport::identity(schema, session),
        }
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        self.inner.schema()
    }

    pub(crate) fn export(
        &self,
        array: ArrayRef,
        opts: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> DfResult<RecordBatch> {
        self.inner.export_with(
            array,
            opts,
            ctx,
            crate::provider::vortex_to_df_err,
            DataFusionError::from,
            reconcile_batch,
        )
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
    scandal_tokio::arrow_export::array_to_record_batch(
        array,
        schema,
        target_struct_field,
        col_perm,
        export_opts,
        exec_ctx,
    )
    .map_err(crate::provider::vortex_to_df_err)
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
    use arrow_schema::{DataType, Fields, Schema};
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
        let cached = export.inner.cached_fallback_target();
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

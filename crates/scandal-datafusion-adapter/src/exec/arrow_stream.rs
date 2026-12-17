//! Thin `ScanArrayStream -> SendableRecordBatchStream` adapter for DataFusion.
//!
//! Converts Vortex [`ArrayRef`] batches to Arrow [`RecordBatch`]es in one pass using
//! `execute_arrow_with_options` with a positional target and optional column permutation.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{Array, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{Field as ArrowField, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::RecordBatchStream;
use futures::Stream;
use scandal_tokio::ScanArrayStream;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_session::VortexSession;

use super::reconcile_batch;

/// Arrow's target fields are positional. Invert the output permutation once,
/// before export, and apply it to the exported buffers only after conversion.
pub(crate) struct RowExport {
    pub(super) schema: SchemaRef,
    perm: Arc<[usize]>,
    identity: bool,
    target: Option<(ArrowField, DType)>,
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
        // Pruned nested structs require placeholder synthesis. Name-based
        // matching also handles probe layouts with a different physical order.
        let raw = if array.dtype().is_struct() {
            array_to_record_batch(array, &self.schema, None, None, opts, ctx)?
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

fn dtype_matches_target(actual: &DType, target: &DType) -> bool {
    if actual == target {
        return true;
    }
    match (actual, target) {
        (DType::Struct(a_fields, a_null), DType::Struct(t_fields, t_null)) => {
            (!a_null.is_nullable() || t_null.is_nullable())
                && a_fields.names() == t_fields.names()
                && a_fields.fields().len() == t_fields.fields().len()
                && a_fields
                    .fields()
                    .zip(t_fields.fields())
                    .all(|(af, tf)| dtype_matches_target(&af, &tf))
        }
        (DType::List(a_elem, a_null), DType::List(t_elem, t_null)) => {
            (!a_null.is_nullable() || t_null.is_nullable()) && dtype_matches_target(a_elem, t_elem)
        }
        (
            DType::FixedSizeList(a_elem, a_size, a_null),
            DType::FixedSizeList(t_elem, t_size, t_null),
        ) => {
            a_size == t_size
                && (!a_null.is_nullable() || t_null.is_nullable())
                && dtype_matches_target(a_elem, t_elem)
        }
        _ => {
            actual.eq_ignore_nullability(target) && (!actual.is_nullable() || target.is_nullable())
        }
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

/// A caller-provided export context must never replace the worker's
/// decoding context. Only the public adapter owns a separate exporter.
enum ExportMode {
    Raw,
    Rows(RowExport),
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
        inner: ScanArrayStream,
        schema: SchemaRef,
        rows: Option<RowExport>,
    ) -> Self {
        Self::with_mode(
            inner,
            schema,
            rows.map_or(ExportMode::Raw, ExportMode::Rows),
        )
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
                    ExportMode::Raw => array_to_record_batch(
                        arr,
                        &this.schema,
                        None,
                        None,
                        &this.export_opts,
                        this.inner.execution_ctx(),
                    ),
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

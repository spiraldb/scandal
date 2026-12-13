//! Thin `ScanArrayStream -> SendableRecordBatchStream` adapter for DataFusion.
//!
//! Converts Vortex [`ArrayRef`] batches to Arrow [`RecordBatch`]es in one pass using
//! `execute_arrow_with_options` (with optional target struct field for pruned-struct placeholders)
//! and optional column permutation.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, StructArray};
use arrow_schema::{Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::RecordBatchStream;
use futures::Stream;
use scandal_tokio::ScanArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};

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
    let batch = RecordBatch::from(sa);
    if let Some(perm) = col_perm {
        let cols: Vec<ArrowArrayRef> = perm
            .iter()
            .map(|&idx| Arc::clone(batch.column(idx)))
            .collect();
        RecordBatch::try_new(Arc::clone(schema), cols).map_err(Into::into)
    } else {
        Ok(batch)
    }
}

/// Thin [`RecordBatchStream`] adapter wrapping [`ScanArrayStream`].
pub struct ScandalArrowStream {
    inner: ScanArrayStream,
    schema: SchemaRef,
    target_struct_field: Option<Arc<ArrowField>>,
    col_perm: Option<Vec<usize>>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
}

impl ScandalArrowStream {
    /// Wraps `inner` to yield Arrow [`RecordBatch`]es matching `schema`.
    #[must_use]
    pub fn new(inner: ScanArrayStream, schema: SchemaRef, exec_ctx: ExecutionCtx) -> Self {
        Self {
            inner,
            schema,
            target_struct_field: None,
            col_perm: None,
            export_opts: ArrowExportOptions::default().with(CompactBuffers(false)),
            exec_ctx,
        }
    }

    /// Sets the target struct field for pruned-struct placeholder synthesis.
    #[must_use]
    pub fn with_target_struct_field(mut self, field: Arc<ArrowField>) -> Self {
        self.target_struct_field = Some(field);
        self
    }

    /// Sets a column permutation to reorder output columns to match `schema`.
    #[must_use]
    pub fn with_col_perm(mut self, perm: Vec<usize>) -> Self {
        self.col_perm = Some(perm);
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
                let res = array_to_record_batch(
                    arr,
                    &this.schema,
                    this.target_struct_field.as_deref(),
                    this.col_perm.as_deref(),
                    &this.export_opts,
                    &mut this.exec_ctx,
                );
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

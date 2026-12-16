//! Arrow `RecordBatch` compatibility shims for `scandal-bench` benchmarks and tests.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{RecordBatch, StructArray};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::Stream;
use scandal::host::{HostIoDriver, HostScanTelemetry, SyncArrayScanner};
use scandal::operator::scan::Scan;
use scandal_tokio::{IoPumpMetrics, ScanArrayStream, SharedIoPump};
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_err};

/// Arrow `RecordBatch` wrapper around [`ScanArrayStream`].
pub struct PartitionStream {
    inner: ScanArrayStream,
    exec_ctx: ExecutionCtx,
    export_opts: ArrowExportOptions,
    cached_schema: Option<SchemaRef>,
}

impl PartitionStream {
    pub fn try_new(scan: Arc<Scan>, pump: Arc<SharedIoPump>) -> VortexResult<Self> {
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        Ok(Self {
            inner: ScanArrayStream::try_new(scan, pump)?,
            exec_ctx,
            export_opts: ArrowExportOptions::default().with(CompactBuffers(false)),
            cached_schema: None,
        })
    }

    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.cached_schema.as_ref()
    }

    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.inner.telemetry()
    }

    #[must_use]
    pub fn pump_metrics(&self) -> IoPumpMetrics {
        self.inner.pump_metrics()
    }
}

impl Stream for PartitionStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Some(Ok(arr))) => {
                let arrow_arr =
                    arr.execute_arrow_with_options(None, &this.export_opts, &mut this.exec_ctx)?;
                let rb = if let Some(sa) = arrow_arr.as_any().downcast_ref::<StructArray>() {
                    RecordBatch::from(sa)
                } else {
                    let schema = Arc::new(Schema::new(vec![Field::new(
                        "col0",
                        arrow_arr.data_type().clone(),
                        true,
                    )]));
                    RecordBatch::try_new(schema, vec![arrow_arr]).map_err(|e| vortex_err!("{e}"))?
                };
                if this.cached_schema.is_none() {
                    this.cached_schema = Some(rb.schema());
                }
                Poll::Ready(Some(Ok(rb)))
            }
        }
    }
}

/// Single-stream `RecordBatch` wrapper around [`ScanArrayStream`].
pub struct RecordBatchStream {
    inner: PartitionStream,
}

impl RecordBatchStream {
    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.inner.schema()
    }
    pub fn try_new(
        scan: Arc<Scan>,
        _workers: usize,
        io_driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<Self> {
        let pump = SharedIoPump::try_new(Arc::clone(scan.scheduler()), io_driver)?;
        Ok(Self {
            inner: PartitionStream::try_new(scan, pump)?,
        })
    }

    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.inner.telemetry()
    }
}

impl Stream for RecordBatchStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().inner).poll_next(cx)
    }
}

/// Synchronous `RecordBatch` wrapper around [`SyncArrayScanner`].
pub struct SyncPullScanner {
    inner: SyncArrayScanner,
    exec_ctx: ExecutionCtx,
    export_opts: ArrowExportOptions,
    cached_schema: Option<SchemaRef>,
}

impl SyncPullScanner {
    pub fn try_new(
        scan: Arc<Scan>,
        num_workers: usize,
        io_driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<Self> {
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        Ok(Self {
            inner: SyncArrayScanner::try_new(scan, num_workers, io_driver)?,
            exec_ctx,
            export_opts: ArrowExportOptions::default().with(CompactBuffers(false)),
            cached_schema: None,
        })
    }

    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.cached_schema.as_ref()
    }

    pub fn next_batch(&mut self) -> VortexResult<Option<RecordBatch>> {
        match self.inner.next_array()? {
            None => Ok(None),
            Some(arr) => {
                let arrow_arr =
                    arr.execute_arrow_with_options(None, &self.export_opts, &mut self.exec_ctx)?;
                let rb = if let Some(sa) = arrow_arr.as_any().downcast_ref::<StructArray>() {
                    RecordBatch::from(sa)
                } else {
                    let schema = Arc::new(Schema::new(vec![Field::new(
                        "col0",
                        arrow_arr.data_type().clone(),
                        true,
                    )]));
                    RecordBatch::try_new(schema, vec![arrow_arr]).map_err(|e| vortex_err!("{e}"))?
                };
                if self.cached_schema.is_none() {
                    self.cached_schema = Some(rb.schema());
                }
                Ok(Some(rb))
            }
        }
    }

    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.inner.telemetry()
    }
}

//! One caller-driven stream per client. Reads live only while the client polls.
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::arrow_export::ArrowBatchExport;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use futures::future::{BoxFuture, FutureExt, poll_fn};
use futures::stream::{FuturesUnordered, StreamExt};
use futures::task::AtomicWaker;
use scandal::gather::{Delivery, Gather};
use scandal::scan::Stats;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::vortex_err;

use crate::host::{Host, now};
use crate::{ScandalTable, to_df};

/// One pinned epoch. Inputs use the same physical addresses as Batch::positions.
/// Deleted and out-of-range positions are reported by request ordinal.
pub struct Take {
    table: ScandalTable,
    gather: Arc<Gather>,
    wake: Arc<AtomicWaker>,
    reads: FuturesUnordered<BoxFuture<'static, ()>>,
    done: bool,
    metrics: Option<(ExecutionPlanMetricsSet, usize)>,
    export: ArrowBatchExport,
    ctx: ExecutionCtx,
}

impl ScandalTable {
    // Predicate pruning at manifest binding would renumber files. Resolve
    // the complete snapshot before accepting physical addresses.
    pub(crate) async fn position_source(&self) -> Result<Self> {
        let table = if let Some(t) = &self.0.snapshot {
            self.0
                .positions
                .get_or_try_init(|| async {
                    let state = datafusion::execution::SessionStateBuilder::new()
                        .with_runtime_env(Arc::clone(&t.env))
                        .build();
                    self.directory(&state, t, &[]).await
                })
                .await?
                .clone()
        } else {
            self.clone()
        };
        table.0.files.pin_positions().await.map_err(to_df)?;
        Ok(table)
    }

    /// Save this opaque token with an external index. Unversioned inputs
    /// support positions only within this open table.
    pub async fn position_revision(&self) -> Result<String> {
        let source = self.position_source().await?;
        source
            .0
            .files
            .0
            .position_revision(crate::files::Version::revision)
            .map_err(to_df)
    }

    /// Pin the directory for Scan and Gather and reject stale saved addresses.
    pub async fn at_revision(&self, expected: &str) -> Result<Self> {
        let table = self.position_source().await?;
        if table
            .0
            .files
            .0
            .position_revision(crate::files::Version::revision)
            .map_err(to_df)?
            != expected
        {
            return datafusion::common::plan_err!("stale position revision");
        }
        Ok(table)
    }

    /// Announce up to the task batch size per call. No work starts on another runtime.
    pub async fn take(&self, columns: Vec<usize>, task: &TaskContext) -> Result<Take> {
        let table = self.position_source().await?;
        let t = &table.0;
        let wake = Arc::new(AtomicWaker::new());
        let signal = Arc::clone(&wake);
        let mut config = Host::config(
            &t.files,
            &t.session,
            task,
            1,
            Arc::new(move || signal.wake()),
        );
        config.batch_rows = task.session_config().batch_size();
        let schema = table.schema();
        let position = schema
            .fields()
            .get(t.schema.fields().len())
            .map(|f| f.name().as_str().into());
        let schema = Arc::new(schema.project(&columns)?);
        let gather = Gather::open_with_position(Arc::clone(&t.plan), columns, config, position)
            .map_err(to_df)?;
        Ok(Take {
            table: table.clone(),
            gather,
            wake,
            reads: FuturesUnordered::new(),
            done: false,
            metrics: None,
            export: ArrowBatchExport::identity(schema, &t.session),
            ctx: t.session.create_execution_ctx(),
        })
    }
}

impl Take {
    pub(crate) fn report_to(&mut self, metrics: ExecutionPlanMetricsSet, partition: usize) {
        self.metrics = Some((metrics, partition));
    }

    pub fn announce(&mut self, id: u64, positions: Arc<[u64]>) -> Result<()> {
        self.gather
            .announce(id, positions)
            .map_err(to_df)
            .inspect_err(|_| self.stop())
    }

    pub fn cancel(&self, id: u64) {
        self.gather.cancel(id);
    }

    pub fn end(&self) {
        self.gather.end();
    }

    /// Increase lookahead while pages_decoded per delivered row falls and memory permits.
    pub fn stats(&self) -> Stats {
        self.gather.stats()
    }

    pub fn max_batch_rows(&self) -> usize {
        self.gather.max_batch_rows()
    }

    /// Return live rows in announcement order. Announce or cancel between calls.
    /// After end and the last delivery, validate the snapshot and return None.
    pub async fn next_batch(&mut self) -> Result<Option<TakeBatch>> {
        if self.done {
            return Ok(None);
        }
        let result = match poll_fn(|cx| self.drive(cx)).await {
            Ok(Some(item)) => {
                let missing = item.missing().to_vec();
                let options = ArrowExportOptions::default().with(CompactBuffers(false));
                self.export
                    .export(item.array, &options, &mut self.ctx)
                    .map(|batch| {
                        Some(TakeBatch {
                            id: item.id,
                            batch,
                            missing,
                        })
                    })
                    .map_err(to_df)
            }
            Ok(None) => self
                .table
                .0
                .files
                .validate(None)
                .await
                .map(|_| None)
                .map_err(to_df),
            Err(e) => Err(e),
        };
        if !matches!(result, Ok(Some(_))) {
            self.stop();
        }
        result
    }

    fn stop(&mut self) {
        self.done = true;
        self.gather.abort(vortex_err!("take stopped"));
        self.reads.clear();
    }

    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Delivery>>> {
        self.wake.register(cx.waker());
        loop {
            if let Poll::Ready(item) = self.gather.pop().map_err(to_df)? {
                return Poll::Ready(Ok(item));
            }
            let progress = self.gather.turn().map_err(to_df)?;
            for _ in 0..self.gather.more_reads() {
                let Some(read) = self.gather.next_read(now()) else {
                    break;
                };
                let files = Arc::clone(&self.table.0.files);
                let span = files.0.span(&read).map_err(to_df)?;
                self.reads.push(
                    async move {
                        let sent = now();
                        let result = files.read(span).await;
                        read.complete_timed(sent, now, result);
                    }
                    .boxed(),
                );
            }
            if !matches!(self.reads.poll_next_unpin(cx), Poll::Ready(Some(()))) && !progress {
                return Poll::Pending;
            }
        }
    }
}

impl Drop for Take {
    fn drop(&mut self) {
        if !self.done {
            self.stop()
        }
        if let Some((metrics, partition)) = &self.metrics {
            let stats = self.stats();
            for (name, value) in [
                ("reads", stats.reads),
                ("bytes_read", stats.bytes_read),
                ("pages_decoded", stats.pages_decoded),
                ("bytes_decoded", self.gather.decoded()),
            ] {
                MetricBuilder::new(metrics)
                    .counter(name, *partition)
                    .add(usize::try_from(value).unwrap_or(usize::MAX));
            }
        }
    }
}

/// One announced batch. Missing ordinals count from zero, including repeats.
#[derive(Debug)]
pub struct TakeBatch {
    pub id: u64,
    pub batch: RecordBatch,
    pub missing: Vec<u32>,
}

//! One caller-driven stream per client. Reads live only while the client polls.
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, Stream, StreamExt};
use futures::task::AtomicWaker;
use scandal_next::gather::{Delivery, Gather};
use scandal_next::scan::Stats;
use scandal_tokio::arrow_export::ArrowBatchExport;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::vortex_err;

use crate::host::{Host, now};
use crate::{NextTable, to_df};

/// One pinned epoch. Inputs use the same physical addresses as Batch::positions.
/// Deleted and out-of-range positions are reported by request ordinal.
pub struct Take {
    table: NextTable,
    gather: Arc<Gather>,
    wake: Arc<AtomicWaker>,
    reads: FuturesUnordered<BoxFuture<'static, ()>>,
    check: Option<BoxFuture<'static, Result<()>>>,
    done: bool,
    export: ArrowBatchExport,
    ctx: ExecutionCtx,
}

impl NextTable {
    // Predicate pruning at manifest binding would renumber files. Resolve
    // the complete snapshot before accepting physical addresses.
    pub(crate) async fn position_source(&self) -> Result<Self> {
        let table = if let Some((t, env)) = &self.0.iceberg {
            let state = datafusion::execution::SessionStateBuilder::new()
                .with_runtime_env(Arc::clone(env))
                .build();
            self.directory(&state, t, &[]).await?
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
        let schema = Arc::new(t.schema.project(&columns)?);
        let gather = Gather::open(Arc::clone(&t.plan), columns, config).map_err(to_df)?;
        Ok(Take {
            table: table.clone(),
            gather,
            wake,
            reads: FuturesUnordered::new(),
            check: None,
            done: false,
            export: ArrowBatchExport::identity(schema, &t.session),
            ctx: t.session.create_execution_ctx(),
        })
    }
}

impl Take {
    pub fn announce(&self, id: u64, positions: Arc<[u64]>) -> Result<()> {
        self.gather.announce(id, positions).map_err(to_df)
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

    /// Each item carries its announcement ID, live rows and missing request ordinals.
    pub fn arrow(&mut self) -> impl Stream<Item = Result<(u64, RecordBatch, Vec<u32>)>> + '_ {
        futures::stream::poll_fn(move |cx| {
            let Some(item) = futures::ready!(Pin::new(&mut *self).poll_next(cx)) else {
                return Poll::Ready(None);
            };
            Poll::Ready(Some(item.and_then(|delivery| {
                let missing = delivery.missing().to_vec();
                let options = ArrowExportOptions::default().with(CompactBuffers(false));
                let batch = self
                    .export
                    .export(delivery.array, &options, &mut self.ctx)
                    .map_err(to_df)?;
                Ok((delivery.id, batch, missing))
            })))
        })
    }

    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Delivery>>> {
        self.wake.register(cx.waker());
        loop {
            if let Some(check) = self.check.as_mut() {
                return check.poll_unpin(cx).map(|result| result.map(|()| None));
            }
            match self.gather.pop().map_err(to_df)? {
                Poll::Ready(Some(batch)) => return Poll::Ready(Ok(Some(batch))),
                Poll::Ready(None) => {
                    let files = Arc::clone(&self.table.0.files);
                    self.check =
                        Some(async move { files.validate(None).await.map_err(to_df) }.boxed());
                    continue;
                }
                Poll::Pending => {}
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
                        let result = files.read(span).await;
                        read.complete(now(), result);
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

impl Stream for Take {
    type Item = Result<Delivery>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let result = futures::ready!(self.drive(cx));
        self.done = !matches!(result, Ok(Some(_)));
        Poll::Ready(result.transpose())
    }
}

impl Drop for Take {
    fn drop(&mut self) {
        if !self.done {
            self.gather.abort(vortex_err!("take dropped"));
        }
    }
}

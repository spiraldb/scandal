//! Drive Lance's structural page schedulers without a runtime. The public
//! DecodeBatchScheduler constructor initializes every page, so assemble the
//! projected field tree here and pass the selected ranges to initialize.

mod columns;
#[cfg(test)]
mod tests;

use arrow58::{array::AsArray, datatypes::Schema as ArrowSchema, record_batch::RecordBatch};
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use lance_core::datatypes::Schema;
use lance_encoding::{
    decoder::{
        ColumnInfo, FilterExpression, LoadedPageShard, NextDecodeTask, ScheduledScanLine,
        SchedulerContext, StructuralFieldDecoder, StructuralFieldScheduler,
    },
    encodings::logical::r#struct::{StructuralStructDecoder, StructuralStructScheduler},
};
use scandal::{io::DecodePlan, plan::IoContext};
use std::{ops::Range, sync::Arc};
use vortex_error::{VortexResult, vortex_err};

use crate::external;
use columns::Columns;

// A scheduling job borrows the scheduler and is not Send. Finish staging
// requests synchronously, then retain only the owned page futures.
fn schedule(
    root: &StructuralStructScheduler,
    ranges: &[Range<u64>],
    filter: &FilterExpression,
    context: &mut SchedulerContext,
) -> VortexResult<Vec<ScheduledScanLine>> {
    let mut job = root.schedule_ranges(ranges, filter).map_err(external)?;
    let mut lines = Vec::new();
    loop {
        let next = job.schedule_next(context).map_err(external)?;
        context.flush_io();
        if next.is_empty() {
            return Ok(lines);
        }
        lines.extend(next);
    }
}

struct LoadedLine {
    rows: u64,
    pages: Vec<LoadedPageShard>,
}

impl LoadedLine {
    async fn load(line: ScheduledScanLine) -> VortexResult<Self> {
        let mut pages = Vec::with_capacity(line.decoders.len());
        for message in line.decoders {
            pages.push(message.into_structural().0.await.map_err(external)?);
        }
        Ok(Self {
            rows: line.rows_scheduled,
            pages,
        })
    }
}

struct Batches {
    root: StructuralStructDecoder,
    lines: BoxStream<'static, VortexResult<LoadedLine>>,
    remaining: u64,
    available: u64,
    size: u64,
}

impl Batches {
    async fn next(mut self) -> VortexResult<Option<(NextDecodeTask, Self)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let count = self.size.min(self.remaining);
        while self.available < count {
            let line = self
                .lines
                .try_next()
                .await?
                .ok_or_else(|| vortex_err!("Lance page schedule ended early"))?;
            for page in line.pages {
                self.root.accept_page(page).map_err(external)?;
            }
            self.available += line.rows;
        }
        let task = self.root.drain_batch_task(count).map_err(external)?;
        self.available -= count;
        self.remaining -= count;
        Ok(Some((task, self)))
    }
}

pub(super) async fn structural(
    schema: &Schema,
    infos: Vec<Arc<ColumnInfo>>,
    ranges: &[Range<u64>],
    rows: u64,
    mut context: SchedulerContext,
    io: &mut IoContext<'_>,
    plan: DecodePlan,
) -> VortexResult<Vec<RecordBatch>> {
    let fields = ArrowSchema::from(schema).fields;
    let children = Columns::project(&schema.fields, infos)?;
    let mut scheduler = StructuralStructScheduler::new(children, fields.clone());
    let filter = FilterExpression::no_filter();
    scheduler
        .initialize(Some(ranges), &filter, &context)
        .await
        .map_err(external)?;
    let lines = schedule(&scheduler, ranges, &filter, &mut context)?;
    drop(scheduler);
    let batches = Batches {
        root: StructuralStructDecoder::new(fields, true, true, false).map_err(external)?,
        // Only this window's lines are staged. Overlap indirect payload reads
        // while preserving page order for the decoder. DecodePlan owns batch credit.
        lines: stream::iter(lines)
            .map(LoadedLine::load)
            .buffered(io.admission_width(None))
            .boxed(),
        remaining: rows,
        available: 0,
        size: u64::from(plan.batch_rows()),
    };
    collect(stream::try_unfold(batches, Batches::next), io, plan).await
}

pub(super) fn collect<'a>(
    tasks: impl Stream<Item = VortexResult<NextDecodeTask>> + Send + 'static,
    io: &'a IoContext<'_>,
    plan: DecodePlan,
) -> impl Future<Output = VortexResult<Vec<RecordBatch>>> + Send + 'a {
    let tasks = tasks.map(move |task| async move {
        let task = task?;
        io.compute(move |_| {
            let (array, _) = task.task.decode().map_err(external)?;
            Ok(RecordBatch::from(array.as_struct()))
        })
        .await
    });
    plan.ordered(Box::pin(tasks)).try_collect()
}

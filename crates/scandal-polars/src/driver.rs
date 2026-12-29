//! Scan and Gather use the same worker pool, read loop and ordered Arrow export.
use std::sync::Arc;
use std::task::Poll;

use scandal::gather::Gather;
use scandal::plan::Plan;
use scandal::scan::{Config, Progress, Query, Scan, Stats, Worker};
use scandal_store::{Files, LocalReader};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::now;
use scandal::scan::{Read, ReadSource, ReaderQueue};

/// Steps before a seat lets queued network reads use its thread.
const STEPS: usize = 8;

pub(crate) enum Job {
    Scan(Query),
    Take(Vec<usize>, Vec<u64>),
}

pub(crate) enum Running {
    Scan(Scan),
    Take(Arc<Gather>),
}

impl Job {
    pub fn open(self, plan: Arc<Plan>, config: Config) -> VortexResult<Running> {
        match self {
            Self::Scan(query) => Ok(Running::Scan(Scan::open(plan, query, config)?)),
            Self::Take(columns, positions) => {
                let gather = Gather::open(plan, columns, config)?;
                for (i, chunk) in positions.chunks(gather.max_batch_rows()).enumerate() {
                    gather.announce(i as u64, Arc::from(chunk))?;
                }
                gather.end();
                Ok(Running::Take(gather))
            }
        }
    }
}

pub(crate) enum Seat<'a> {
    Scan(Worker),
    Take(&'a Arc<Gather>),
}

impl Running {
    pub fn worker(&self) -> Seat<'_> {
        match self {
            Self::Scan(scan) => Seat::Scan(scan.worker()),
            Self::Take(gather) => Seat::Take(gather),
        }
    }

    pub fn stats(&self) -> Stats {
        match self {
            Self::Scan(scan) => scan.stats(),
            Self::Take(gather) => gather.stats(),
        }
    }

    pub fn cancel(&self) {
        let error = vortex_err!("Polars closed the iterator");
        match self {
            Self::Scan(scan) => scan.cancel(error),
            Self::Take(gather) => gather.abort(error),
        }
    }
}

impl ReadSource for Running {
    fn more_reads(&self) -> usize {
        match self {
            Self::Scan(s) => s.more_reads(),
            Self::Take(g) => g.more_reads(),
        }
    }
    fn next_read(&self, t: u64) -> Option<Read> {
        match self {
            Self::Scan(s) => s.next_read(t),
            Self::Take(g) => g.next_read(t),
        }
    }
}

pub(crate) struct Reads {
    pub input: Arc<Files>,
    pub scan: Arc<Running>,
    pub queue: Option<Arc<ReaderQueue>>,
    pub tasks: JoinSet<VortexResult<()>>,
    pub local: LocalReader,
}

impl Reads {
    fn poll(&mut self) -> VortexResult<bool> {
        let Some(queue) = &self.queue else {
            let sent = now();
            let Some(read) = self.scan.next_read(sent) else {
                return Ok(false);
            };
            let bytes = self
                .input
                .0
                .span(&read)
                .and_then(|span| self.input.read_local(span, &mut self.local));
            read.complete_timed(sent, now, bytes);
            return Ok(true);
        };
        while let Some(result) = self.tasks.try_join_next() {
            result.map_err(|e| vortex_err!("reader task: {e}"))??;
        }
        for work in queue.fill(&self.scan) {
            let files = Arc::clone(&self.input);
            let scan = Arc::clone(&self.scan);
            self.tasks.spawn(async move {
                let input = Arc::clone(&files);
                files
                    .drive(async move {
                        let first = work.next_read(&scan, now());
                        input.remote(first, || scan.next_read(now())).await;
                        Ok(())
                    })
                    .await
            });
        }
        Ok(false)
    }
}

impl Seat<'_> {
    pub async fn next(
        &mut self,
        reads: &mut Reads,
        wake: &Notify,
    ) -> VortexResult<Option<(u64, ArrayRef)>> {
        let mut left = STEPS;
        loop {
            if left == 0 {
                tokio::task::yield_now().await;
                left = STEPS;
            }
            left -= 1;
            let progress = wake.notified();
            let idle = match self {
                Self::Scan(worker) => match worker.step(now)? {
                    Progress::Done => return Ok(None),
                    Progress::Output(batch) => {
                        worker.handoff(None);
                        return Ok(Some((batch.sequence, batch.array)));
                    }
                    Progress::Continue => false,
                    Progress::Idle => true,
                },
                Self::Take(gather) => match gather.pop()? {
                    Poll::Ready(None) => return Ok(None),
                    Poll::Ready(Some(batch)) => {
                        vortex_ensure!(batch.missing().is_empty(), "missing dense row");
                        return Ok(Some((batch.id, batch.array)));
                    }
                    Poll::Pending => !gather.turn()?,
                },
            };
            if !reads.poll()? && idle {
                tokio::select! {
                    _ = progress => {},
                    Some(result) = reads.tasks.join_next(), if !reads.tasks.is_empty() => {
                        result.map_err(|e| vortex_err!("reader task: {e}"))??;
                    },
                }
            }
        }
    }
}

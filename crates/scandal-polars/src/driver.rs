//! Scan and Gather use the same worker pool, read loop and ordered Arrow export.
use std::sync::Arc;
use std::task::Poll;

use scandal::files::Reader;
use scandal::gather::Gather;
use scandal::plan::Plan;
use scandal::scan::{Config, Progress, Query, Scan, Stats, Worker};
use tokio::sync::Notify;
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::files::{Input, Local};
use crate::now;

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
    Scan(&'a Scan, Worker),
    Take(&'a Arc<Gather>),
}

impl Running {
    pub fn worker(&self) -> Seat<'_> {
        match self {
            Self::Scan(scan) => Seat::Scan(scan, scan.worker()),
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

impl Seat<'_> {
    pub async fn next(
        &mut self,
        input: &Input,
        reader: &mut Reader<Local>,
        wake: &Notify,
    ) -> VortexResult<Option<(u64, ArrayRef)>> {
        loop {
            let progress = wake.notified();
            let idle = match self {
                Self::Scan(_, worker) => match worker.step(now)? {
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
            let sent = now();
            let read = match self {
                Self::Scan(scan, _) => scan.next_read(sent),
                Self::Take(gather) => gather.next_read(sent),
            };
            if let Some(read) = read {
                let bytes = input
                    .files
                    .span(&read)
                    .and_then(|span| input.read(reader, span));
                read.complete_timed(sent, now, bytes);
            } else if idle {
                progress.await;
            }
        }
    }
}

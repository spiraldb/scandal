// SPDX-License-Identifier: Apache-2.0
//! One position stream per physical operator. Workers lend their next
//! positions while retrieving the result for their previous input.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock};
use std::task::Poll;

use parking_lot::Mutex;
use scandal::files::Reader;
use scandal::gather::{Delivery, Gather};
use scandal::scan::LinkEstimate;
use vortex::array::VortexSessionExecute;
use vortex::error::{VortexResult, vortex_bail, vortex_err};

use super::{Drain, File, now};
use crate::cpp;
use crate::duckdb::DataChunkRef;
use crate::native_io::{WaitQueue, Waiting, WorkerWaitState};
use crate::table_scan::{ArrayExporter, ConversionCache, TableBindState, duckdb_vector_size};

pub(crate) struct TakeState {
    workers: usize,
    shared: OnceLock<VortexResult<Stream>>,
}

struct Stream {
    pool: Option<Drain>,
    file: Arc<File>,
    gather: Arc<Gather>,
    bell: Arc<WaitQueue>,
    ready: Mutex<Vec<Delivery>>,
    cache: ConversionCache,
}

impl TakeState {
    pub(crate) fn new(workers: usize) -> Self {
        Self {
            workers,
            shared: OnceLock::new(),
        }
    }
}

impl Stream {
    fn receive(&self, ticket: u64) -> VortexResult<Delivery> {
        let mut reader = Reader::default();
        let mut wait = WorkerWaitState::default();
        loop {
            if self.file.interrupted() {
                vortex_bail!("DuckDB query interrupted")
            }
            let waiter = self.bell.waiter_at(self.bell.epoch());
            {
                let mut ready = self.ready.lock();
                if let Some(index) = ready.iter().position(|d| d.id == ticket) {
                    return Ok(ready.swap_remove(index));
                }
            }
            if let Poll::Ready(result) = self.gather.pop()? {
                let batch = result.ok_or_else(|| vortex_err!("missing position batch"))?;
                if batch.id == ticket {
                    return Ok(batch);
                }
                // Delivery order is global. The corresponding input still
                // belongs to its announcing worker, even after a task moves.
                self.ready.lock().push(batch);
                self.bell.notify_all();
                continue;
            }
            let advanced = self.gather.turn()?;
            if let Some(read) = self.gather.next_read(now()) {
                if let Some(pool) = &self.pool {
                    let file = Arc::clone(&self.file);
                    pool.0.metadata(move || {
                        let sent = now();
                        let bytes = catch_unwind(AssertUnwindSafe(|| {
                            file.fetch_read(&read, &mut Reader::default())
                        }))
                        .unwrap_or_else(|_| Err(vortex_err!("position read panicked")));
                        read.complete_timed(sent, now, bytes);
                    })?;
                } else {
                    let sent = now();
                    let bytes = self.file.fetch_read(&read, &mut reader);
                    read.complete_timed(sent, now, bytes);
                }
            } else if !advanced {
                wait.wait(waiter, Waiting::Block, || self.file.interrupted())?;
            }
        }
    }
}

impl TableBindState {
    pub(crate) fn take(
        &self,
        context: cpp::duckdb_client_context,
        state: &TakeState,
        fields: &[usize],
        (previous, id, ids): (u64, u64, &[u64]),
        chunk: Option<&mut DataChunkRef>,
        keep: &mut [u32],
    ) -> VortexResult<usize> {
        let bound = self.source.as_ref();
        let files = &bound.files;
        let stream = state
            .shared
            .get_or_init(|| {
                let file = Arc::new(File::new(Arc::clone(files), context));
                if let Some(query) = bound.query {
                    query.validate(context)?;
                }
                files.validate_positions(&file.context)?;
                let bell = Arc::new(WaitQueue::new());
                let wake = Arc::clone(&bell);
                let mut config = bound.config(files, context, state.workers);
                config.batch_rows = duckdb_vector_size();
                config.notify = Arc::new(move || {
                    wake.notify_all();
                });
                let pool = if files.remote {
                    config.link = LinkEstimate::OBJECT_STORE;
                    file.pool()
                } else {
                    None
                };
                Ok(Stream {
                    pool,
                    file,
                    gather: Gather::open(Arc::clone(&bound.plan), fields.to_vec(), config)?,
                    bell,
                    ready: Mutex::default(),
                    cache: ConversionCache::accounted(crate::allocator::Account::new(context)),
                })
            })
            .as_ref()
            .map_err(Clone::clone)?;
        if !ids.is_empty() {
            stream.gather.announce(id, Arc::from(ids))?;
        }
        if keep.is_empty() {
            return Ok(0);
        }
        let batch = stream.receive(previous)?;
        files.validate(&stream.file.context)?;
        let mut missing = batch.missing().iter().copied().peekable();
        let count =
            u32::try_from(keep.len()).map_err(|_| vortex_err!("position batch too large"))?;
        let live = (0..count).filter(|i| missing.next_if_eq(i).is_none());
        for (out, i) in keep.iter_mut().zip(live) {
            *out = i;
        }
        let count = batch.array.len();
        if let Some(chunk) = chunk {
            let mut exporter = ArrayExporter::try_new_from_array(
                batch.array,
                &stream.cache,
                files.session.create_execution_ctx(),
            )?;
            exporter.export(chunk, None)?;
        }
        Ok(count)
    }
}

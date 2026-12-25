// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

use std::sync::{Arc, OnceLock};
use std::sync::atomic::Ordering::Relaxed;
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::time::Instant;

use scandal::ScanSessionExt;
use scandal::operator::scan::ColumnFacts;
use scandal::io::{ByteRead, ObjectId, ObjectIdentity};
use scandal::sync::WaitQueue;
use scandal_next::condition::Advice;
use scandal_next::plan::Plan;
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Read, Scan, Wanted, Worker};
use static_assertions::assert_impl_all;
use vortex::array::ArrayRef;
use vortex::buffer::Alignment;
use vortex::error::{VortexResult, vortex_bail, vortex_err};

use crate::duckdb::TableInitInput;
use crate::native_io::{
    ClientContextPtr, DuckDbFileSystem, DuckDbReadTask, IoWait, MAX_READ_TASKS, NATIVE_IO_STATS,
    Polled, SnapshotReader, Waiting, WorkerWaitState,
};
use crate::table_function::bind_output;
use crate::registration::NextOpen;
use crate::{BindInput, ObjectReader, cpp};

pub(super) struct Bound {
    pub plan: Arc<Plan>,
    identity: ObjectIdentity,
    snapshot: SnapshotReader,
    pub(super) query: Option<super::files::Query>,
    pub(super) facts: Vec<OnceLock<(usize, ColumnFacts)>>,
}

impl Bound {
    pub fn bind(open: &NextOpen, input: BindInput<'_>, context: cpp::duckdb_client_context, allow_statistics: bool) -> VortexResult<Self> {
        let [path] = input.paths else { vortex_bail!("next requires a single file") };
        let session = input.session.clone();
        // SAFETY: the filesystem and synchronous load end within this bind.
        let fs = Arc::new(unsafe { DuckDbFileSystem::new(context, session.clone()) });
        let len = fs.open_file(ObjectId(0), path)?;
        let identity = super::files::file_spec(path).identity;
        let cell = open(input, len, &|sidecar| fs.sidecar_size(sidecar))?;
        let load = Host::new(context, fs.clone(), identity.clone(), false,
            |config| Ok(Scan::load(&cell, config)), Config::new(session))?;
        match load.next(&mut load.local(), Waiting::Block) {
            Polled::Ready(None) => {}
            Polled::Ready(Some(Err(error))) => return Err(error),
            _ => vortex_bail!("unexpected output from a metadata load"),
        }
        let plan = load.scan.value(&cell).ok_or_else(|| vortex_err!("no file metadata"))?;
        let snapshot = fs.snapshot(ObjectId(0), &identity)?
            .ok_or_else(|| vortex_err!("need a local file handle or a versioned object"))?;
        let query = allow_statistics.then(|| super::files::Query::current(context)).flatten();
        let columns = plan.dtype().as_struct_fields_opt().map_or(0, |s| s.nfields());
        let facts = vec![OnceLock::new(); columns];
        Ok(Self { plan: Arc::clone(&plan), identity, snapshot, query, facts })
    }

    pub fn start(&self, input: &TableInitInput, output: &[u64], limit: Option<u64>) -> VortexResult<Host> {
        let bind = input.bind_data();
        let (filter, advisory, emit, _) = bind_output(input, true, output, &[])?;
        // DuckDB still checks advisory predicates. An unsupported hint is safe to discard.
        let wanted = match advisory.and_then(|expr| Advice::new(expr).ok()) {
            Some(advice) => {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_advice.fetch_add(1, Relaxed);
                }
                Wanted::Candidates(vec![advice])
            }
            None => limit.map_or(Wanted::All, Wanted::First),
        };
        let query = Query { emit, filter: filter.filter, ordered: limit.is_some(), wanted };
        let context = input.client_context();
        if let Some(query) = self.query {
            query.validate(context)?;
        }
        // SAFETY: DuckDB retires its async tasks before releasing this execution context.
        let reader = unsafe { self.snapshot.for_execution(context) };
        Host::new(context, reader, self.identity.clone(), bind.is_remote,
            |config| Scan::open(self.plan.clone(), query, config), Config::new(bind.session.clone()))
    }
}

pub(crate) struct File {
    reader: Arc<dyn ObjectReader>,
    identity: ObjectIdentity,
    start: Instant,
    context: ClientContextPtr,
}

impl File {
    fn now(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    fn interrupted(&self) -> bool {
        // SAFETY: only called within bind, execution or a DuckDB-owned task.
        unsafe { cpp::duckdb_vx_interrupted(self.context.0) }
    }

    pub(crate) fn read(&self, read: Read) {
        let span = read.span();
        let request = ByteRead::Range {
            byte_offset: span.offset, len_bytes: span.len, alignment: Alignment::new(64),
        };
        let result = self.reader.read(ObjectId(0), &self.identity, request)
            .map(|result| result.bytes.unwrap_host());
        read.complete(self.now(), result);
    }
}

pub(super) struct Host {
    pub scan: Scan,
    file: Arc<File>,
    progress: WaitQueue,
    remote: bool,
}

pub(super) struct Local {
    // Withdraw a parked task before dropping the worker can notify its peers.
    wait: WorkerWaitState,
    worker: Worker,
    #[cfg(feature = "_test-harness")]
    thread: ThreadId,
}

assert_impl_all!(Local: Send);
assert_impl_all!(Host: Send, Sync);

impl Host {
    fn new(
        context: cpp::duckdb_client_context, reader: Arc<dyn ObjectReader>, identity: ObjectIdentity,
        remote: bool, open: impl FnOnce(Config) -> VortexResult<Scan>, mut config: Config,
    ) -> VortexResult<Self> {
        if let Some(budget) = config.session.scan_budget() {
            config.memory = budget.capacity_bytes();
        }
        let progress = WaitQueue::new();
        let wake = progress.clone();
        config.notify = Arc::new(move || { wake.notify_all(); });
        if remote {
            config.link = LinkEstimate::OBJECT_STORE;
        }
        let file = Arc::new(File { reader, identity, start: Instant::now(), context: ClientContextPtr(context) });
        Ok(Self { scan: open(config)?, file, progress, remote })
    }

    pub fn local(&self) -> Local {
        Local {
            worker: self.scan.worker(),
            wait: WorkerWaitState::default(),
            #[cfg(feature = "_test-harness")]
            thread: thread::current().id(),
        }
    }

    pub fn next(&self, local: &mut Local, waiting: Waiting<'_>) -> Polled<VortexResult<ArrayRef>> {
        #[cfg(feature = "_test-harness")]
        if local.thread != thread::current().id() {
            local.thread = thread::current().id();
            NATIVE_IO_STATS.next_migrations.fetch_add(1, Relaxed);
        }
        drop(local.wait.withdraw());
        loop {
            if self.file.interrupted() {
                self.scan.cancel(vortex_err!("DuckDB query interrupted"));
            }
            let epoch = self.progress.epoch();
            let capacity = if self.remote { MAX_READ_TASKS } else { 1 };
            match local.worker.step(|| self.file.now(), capacity) {
                Err(error) => return Polled::Ready(Some(Err(error))),
                Ok(Progress::Done) => return Polled::Ready(None),
                Ok(Progress::Output(batch)) => {
                    if cfg!(any(test, feature = "_test-harness")) {
                        NATIVE_IO_STATS.next_bytes.fetch_add(batch.array.nbytes(), Relaxed);
                        NATIVE_IO_STATS.next_rows.fetch_add(batch.array.len() as u64, Relaxed);
                    }
                    return Polled::Ready(Some(Ok(batch.array)));
                }
                Ok(Progress::Continue) => {}
                Ok(Progress::Idle) => {
                    if local.wait.wait(self.progress.waiter_at(epoch), waiting) {
                        return Polled::Blocked(IoWait::Parked);
                    }
                }
                Ok(Progress::Reads(reads)) if self.remote => {
                    let tasks = reads.into_iter()
                        .map(|read| DuckDbReadTask::next(self.file.clone(), read))
                        .collect();
                    NATIVE_IO_STATS.blocked_on_reads.fetch_add(1, Relaxed);
                    return Polled::Blocked(IoWait::Reads(tasks));
                }
                Ok(Progress::Reads(reads)) => {
                    if cfg!(any(test, feature = "_test-harness")) {
                        NATIVE_IO_STATS.inline_reads.fetch_add(reads.len() as u64, Relaxed);
                    }
                    for read in reads {
                        self.file.read(read);
                    }
                }
            }
        }
    }
}

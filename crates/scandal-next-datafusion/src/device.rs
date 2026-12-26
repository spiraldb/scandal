//! The bank of this process and its device: the open files of every table by name, read by a
//! few threads of its own. A read needs no runtime, so no scan fails because the runtime of
//! another has shut down.

use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock, Weak};
use std::thread;
use std::time::Instant;

use parking_lot::{Condvar, Mutex};
use scandal_next::scan::Bank;
use scandal_next::seam::core::{Read, Source, Span};
use scandal_next::seam::{Bytes, Engine};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::files::Opened;

/// Reads at a time, for all scans of the process together, and the threads that do them.
pub(crate) const READERS: usize = 8;
/// Memory of all scans of the process together. This is the one place where the limit is said.
/// DataFusion's memory pool is not asked yet: it would lend this bank its bytes, and take them
/// back by lowering the limit.
pub(crate) const MEMORY: usize = 1 << 30;

pub(crate) struct Desk {
    pub bank: Arc<Bank>,
    started: Instant,
    /// The file that a name is read from, while a table has it open.
    files: Mutex<HashMap<Source, Weak<Opened>>>,
    /// Reads that the bank has submitted and no reader has taken.
    queue: Mutex<VecDeque<Read<Engine>>>,
    ready: Condvar,
    /// How many readers run, once the first read was submitted.
    readers: OnceLock<usize>,
}

pub(crate) fn desk() -> &'static Desk {
    static DESK: OnceLock<Desk> = OnceLock::new();
    DESK.get_or_init(|| Desk {
        bank: Bank::new(MEMORY, READERS, |reads| desk().submit(reads)),
        started: Instant::now(),
        files: Mutex::default(),
        queue: Mutex::default(),
        ready: Condvar::new(),
        readers: OnceLock::new(),
    })
}

impl Desk {
    /// The clock of every scan of the bank.
    pub fn now(&self) -> u64 { u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX) }

    /// The file that reads of this name go to: one that a table has open under it, or else this one.
    pub fn open(&self, source: Source, file: Opened) -> Arc<Opened> {
        let mut files = self.files.lock();
        files.retain(|_, open| open.strong_count() > 0);
        if let Some(open) = files.get(&source).and_then(Weak::upgrade) { return open }
        let file = Arc::new(file);
        files.insert(source, Arc::downgrade(&file));
        file
    }

    fn read(&self, span: &Span) -> VortexResult<ByteBuffer> {
        let file = self.files.lock().get(&span.source).and_then(Weak::upgrade);
        let file = file.ok_or_else(|| vortex_err!("a read of a file that no table has open"))?;
        file.read(span.bytes.start, usize::try_from(span.bytes.end - span.bytes.start)?)
    }

    /// Without a reader the reads are dropped, which fails them.
    fn submit(&'static self, reads: Vec<Read<Engine>>) {
        let readers = *self.readers.get_or_init(|| {
            (0..READERS).filter(|_| thread::Builder::new().name("scandal-read".into()).spawn(|| self.run()).is_ok()).count()
        });
        if readers == 0 {
            drop(reads);
            return self.bank.wake();
        }
        let count = reads.len();
        self.queue.lock().extend(reads);
        for _ in 0..count { self.ready.notify_one(); }
    }

    fn run(&self) {
        loop {
            let read = {
                let mut queue = self.queue.lock();
                loop {
                    if let Some(read) = queue.pop_front() { break read }
                    self.ready.wait(&mut queue);
                }
            };
            // A reader has it from here: the wait in the queue is over.
            let read = read.take(self.now());
            // A read that is lost to a panic is dropped, which fails it. The reader goes on.
            drop(catch_unwind(AssertUnwindSafe(|| {
                let result = self.read(read.span());
                read.complete(result.map(Bytes), self.now());
            })));
            self.bank.wake();
        }
    }
}

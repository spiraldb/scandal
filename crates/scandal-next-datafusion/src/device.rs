//! One process bank and one set of open files. Blocking progress never
//! depends on the runtime (or lifetime) of any particular partition.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use parking_lot::Mutex;
use scandal_next::scan::Bank;
use scandal_next::seam::core::{Read, Source};
use scandal_next::seam::{Bytes, Engine};
use scandal_next_io::{Packet, Readers, Transfer};
use tokio::sync::Notify;
use vortex_error::vortex_err;

use crate::files::Opened;

pub(crate) struct Desk {
    pub bank: Arc<Bank>,
    /// Reads that may be under way: a thread each, as many as the system allows.
    pub slots: usize,
    started: Instant,
    files: Mutex<HashMap<Source, Weak<Opened>>>,
    readers: Readers<Read<Engine>>,
    pub work: Notify,
}

pub(crate) fn desk() -> &'static Desk {
    static DESK: OnceLock<Desk> = OnceLock::new();
    DESK.get_or_init(|| {
        #[cfg(unix)]
        let threads = rustix::process::getrlimit(rustix::process::Resource::Nproc).current;
        #[cfg(not(unix))]
        let threads = None;
        let slots = threads.and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX).max(1);
        let readers = Readers::new(slots,
            |read, helper| desk().read(read, helper),
            |copy| if copy { crate::trace::notified(); desk().work.notify_one() },
            || desk().bank.wake(),
        );
        let send = readers.submitter();
        let bank = Bank::with_readers(usize::MAX, slots, Some(readers.width()), move |reads| {
            send(reads.into_iter().map(|job| Packet {
                bytes: job.span().len(),
                local: cfg!(target_os = "linux"),
                job,
            }).collect());
        });
        Desk {
            bank, slots, started: Instant::now(), files: Mutex::default(), readers, work: Notify::new(),
        }
    })
}

impl Desk {
    /// The clock of every scan of the bank.
    pub fn now(&self) -> u64 { u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX) }

    pub fn open(&self, source: Source, file: Opened) -> Arc<Opened> {
        let mut files = self.files.lock();
        files.retain(|_, open| open.strong_count() > 0);
        if let Some(open) = files.get(&source).and_then(Weak::upgrade) { return open }
        let file = Arc::new(file);
        files.insert(source, Arc::downgrade(&file));
        file
    }

    pub fn try_read(&self, turn_ns: u64) -> bool {
        self.readers.try_read(Some(turn_ns))
    }

    pub(crate) fn read(&self, read: Read<Engine>, helper: bool) -> Result<Option<Transfer>, Read<Engine>> {
        if !read.wanted() { return Ok(None) }
        let span = read.span();
        let files = if helper {
            let Some(files) = self.files.try_lock() else { return Err(read) };
            files
        } else {
            self.files.lock()
        };
        let file = files.get(&span.source).and_then(Weak::upgrade);
        drop(files);
        let start = self.now();
        let result = match (file, usize::try_from(span.len())) {
            (None, _) => Err(vortex_err!("a read of a file that no table has open")),
            (_, Err(error)) => Err(error.into()),
            (Some(file), Ok(len)) if helper => {
                let Some(bytes) = file.cached(span.bytes.start, len) else { return Err(read) };
                Ok(bytes)
            }
            (Some(file), Ok(len)) => file.read(span.bytes.start, len),
        };
        let end = self.now();
        read.take(start).complete(result.map(Bytes), end);
        Ok(Some(Transfer { start, end }))
    }
}

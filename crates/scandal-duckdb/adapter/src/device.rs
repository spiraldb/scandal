// SPDX-License-Identifier: Apache-2.0

//! One device and bank per DuckDB query: a device opens files through the
//! client context of its query, so the scans of other queries cannot read
//! through it, and each query has a ledger of its own. Pipeline workers step
//! their scans and do all decoding. A fixed pool of blocking readers opens
//! files, reads, lands results and submits the bank's refills. After every
//! landing a reader tells the scans of the bank, which only wakes DuckDB
//! tasks and never runs a turn. Drop joins the pool and closes the files
//! before DuckDB can retire its client context.
//!
//! Shares handle safety checks with native_io::file_system.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
use std::thread;
use std::time::Instant;

use parking_lot::{Condvar, Mutex};
use scandal::io::ByteRead;
use scandal_next::scan::Bank;
use scandal_next::seam::{Bytes, Engine};
use scandal_next_core::seam::{Name, Read, Source, Taken};
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::Alignment;
use vortex::error::{VortexResult, vortex_err};
use vortex::session::VortexSession;

use super::{ClientContextPtr, FsFile, SharedLocalFsFile};
use crate::native_io::panic_message;
use crate::{DuckDbAllocator, cpp};

type FileRead = Box<dyn Fn(Range<u64>) -> VortexResult<Bytes> + Send + Sync>;
type Cursor = Box<dyn FnMut(Range<u64>) -> VortexResult<Bytes> + Send>;

enum File {
    Shared(FileRead),
    Exclusive(Cursor, Vec<u8>),
}

impl File {
    fn checked(self, name: Name<'_>) -> VortexResult<Self> {
        if let Self::Exclusive(_, tag) = &self
            && !name.revision.is_empty() && tag != name.revision
        {
            let path = String::from_utf8_lossy(name.object);
            return Err(vortex_err!("object changed since bind: {path}"));
        }
        Ok(self)
    }
}

enum Access {
    Shared(FileRead),
    Remote(Vec<u8>),
}

#[derive(Default)]
struct Handles {
    access: OnceLock<VortexResult<Access>>,
    idle: Mutex<Vec<Cursor>>,
}

type Open = dyn Fn(Name<'_>) -> VortexResult<File> + Send + Sync;
type Wake = Arc<dyn Fn() + Send + Sync>;

/// The device of each running query, for every scan of it.
static QUERIES: Mutex<Vec<((u64, u64), Weak<Device>)>> = Mutex::new(Vec::new());

pub(crate) struct Device {
    bank: Arc<Bank>,
    pool: Arc<Pool>,
    readers: Vec<thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Queue {
    reads: VecDeque<Read<Engine>>,
    // Queued and executing reads, including refills before their issuer retires.
    files: HashMap<Source, (usize, Arc<Handles>)>,
    closing: bool,
    /// A test parks its worker before any read of its scan starts.
    #[cfg(test)]
    held: bool,
}

impl Queue {
    fn held(&self) -> bool {
        #[cfg(test)]
        { self.held }
        #[cfg(not(test))]
        { false }
    }
}

struct Pool {
    epoch: Instant,
    queue: Mutex<Queue>,
    ready: Condvar,
    open: Box<Open>,
    wakes: Mutex<Arc<Vec<Wake>>>,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl Device {
    /// A name is the DuckDB path and a strong version tag, or for local
    /// files the little-endian (dev, ino, len, mtime_us) from the bind handle.
    /// An empty revision pins the first strong tag, or the handle if untagged.
    ///
    /// # Safety
    /// DuckDB must keep the client context live until Device::drop returns
    /// on a host thread. All readers and handles retire before the context.
    pub(crate) unsafe fn new(
        context: cpp::duckdb_client_context, session: VortexSession, slots: usize, memory: usize,
    ) -> VortexResult<Self> {
        let context = ClientContextPtr(context);
        Self::with_opener(slots, memory, move |name| Self::open(&context, &session, name))
    }

    /// The device of the query `(connection, number)` that runs in `context`. Its first scan
    /// starts it, with the slots and the memory that this scan asks for. A scan outside a query
    /// has one of its own.
    ///
    /// # Safety
    /// As for [`Device::new`], for every scan that holds the device.
    pub(crate) unsafe fn of_query(
        query: Option<(u64, u64)>, context: cpp::duckdb_client_context, session: VortexSession, slots: usize, memory: usize,
    ) -> VortexResult<Arc<Self>> {
        // SAFETY: the caller's.
        let start = || unsafe { Self::new(context, session, slots, memory) }.map(Arc::new);
        let Some(query) = query else { return start() };
        let mut queries = QUERIES.lock();
        queries.retain(|(_, device)| device.strong_count() > 0);
        if let Some(device) = queries.iter().find(|(other, _)| *other == query).and_then(|(_, device)| device.upgrade()) {
            return Ok(device);
        }
        let device = start()?;
        queries.push((query, Arc::downgrade(&device)));
        Ok(device)
    }

    fn open(context: &ClientContextPtr, session: &VortexSession, name: Name<'_>) -> VortexResult<File> {
        let path = std::str::from_utf8(name.object)
            .map_err(|error| vortex_err!("invalid DuckDB file name: {error}"))?;
        let file = FsFile::open(context.0, path)?;
        match SharedLocalFsFile::try_from_fs_file(file) {
            Ok(local) => {
                if !name.revision.is_empty() && !local.local_stats()?.is_some_and(|id| name.revision == id.revision()) {
                    return Err(vortex_err!("object changed since bind: {path}"));
                }
                let allocator = DuckDbAllocator::for_read(session.allocator());
                Ok(File::Shared(Box::new(move |range| {
                    let result = local.read_at(&allocator, Self::request(range)?)?;
                    Ok(Bytes(result.bytes.unwrap_host()))
                })))
            }
            Err(file) => {
                let tag = file.version()?.as_ref().and_then(|v| v.validators())
                    .and_then(|v| v.etag()).unwrap_or_default().as_bytes().to_vec();
                let session = session.clone();
                let read = move |range| {
                    let result = file.read(&session, Self::request(range)?)?;
                    Ok(Bytes(result.bytes.unwrap_host()))
                };
                if tag.is_empty() && name.revision.is_empty() {
                    // Without a validator, reopening could mix two objects.
                    let pinned = Mutex::new(read);
                    Ok(File::Shared(Box::new(move |range| pinned.lock()(range))))
                } else {
                    Ok(File::Exclusive(Box::new(read), tag))
                }
            }
        }
    }

    fn request(range: Range<u64>) -> VortexResult<ByteRead> {
        Ok(ByteRead::Range {
            byte_offset: range.start,
            len_bytes: u32::try_from(range.end - range.start)?,
            alignment: Alignment::new(64),
        })
    }

    fn with_opener(
        slots: usize, memory: usize,
        open: impl Fn(Name<'_>) -> VortexResult<File> + Send + Sync + 'static,
    ) -> VortexResult<Self> {
        if slots == 0 { return Err(vortex_err!("a device needs at least one read slot")); }
        let pool = Arc::new(Pool {
            epoch: Instant::now(),
            queue: Mutex::default(),
            ready: Condvar::new(),
            open: Box::new(open),
            wakes: Mutex::default(),
            reads: 0.into(),
            bytes: 0.into(),
        });
        // A scan may outlive the client context that owns the opener.
        let submit = Arc::downgrade(&pool);
        let bank = Bank::new(memory, slots, move |reads| {
            if let Some(pool) = submit.upgrade() { pool.submit(reads); }
        });
        let scans = Arc::downgrade(&bank);
        Arc::make_mut(&mut pool.wakes.lock()).push(Arc::new(move || {
            if let Some(bank) = scans.upgrade() { bank.wake() }
        }));
        let mut device = Self { bank, pool, readers: Vec::with_capacity(slots) };
        for _ in 0..slots {
            let pool = device.pool.clone();
            let reader = thread::Builder::new().name("scandal-read".into()).spawn(move || pool.run())?;
            device.readers.push(reader);
        }
        Ok(device)
    }

    /// All scans sharing this bank use its clock and file namespace.
    pub(crate) fn bank(&self) -> Arc<Bank> { Arc::clone(&self.bank) }

    pub(crate) fn now(&self) -> u64 { self.pool.now() }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.pool.queue.lock().closing = true;
        self.pool.ready.notify_all();
        for reader in self.readers.drain(..) {
            drop(reader.join());
        }
        // The bank outlives the device while a scan holds it. Its files do not.
        let files = std::mem::take(&mut self.pool.queue.lock().files);
        drop(files);
    }
}

impl Pool {
    fn now(&self) -> u64 { self.epoch.elapsed().as_nanos().try_into().unwrap_or(u64::MAX) }

    fn submit(&self, reads: Vec<Read<Engine>>) {
        let count = reads.len();
        if count == 0 { return; }
        let mut queue = self.queue.lock();
        // No reader is left to take it: a read that is dropped has failed.
        if queue.closing {
            drop(queue);
            drop(reads);
            return self.wake();
        }
        for read in reads {
            queue.files.entry(read.span().source).or_default().0 += 1;
            queue.reads.push_back(read);
        }
        drop(queue);
        for _ in 0..count { self.ready.notify_one(); }
    }

    // A completion can change several gates, even on cancellation. Read
    // carries no public origin. Inspect each registered gate once per event.
    fn wake(&self) {
        let wakes = self.wakes.lock().clone();
        for wake in wakes.iter() { wake(); }
    }

    fn take(&self) -> Option<(Read<Engine>, Arc<Handles>)> {
        let mut queue = self.queue.lock();
        while (queue.reads.is_empty() || queue.held()) && !queue.closing {
            self.ready.wait(&mut queue);
        }
        let read = queue.reads.pop_front()?;
        let handles = queue.files[&read.span().source].1.clone();
        Some((read, handles))
    }

    fn run(&self) {
        while let Some((read, handles)) = self.take() {
            // A reader has it from here: the wait in the queue is over.
            let read = read.take(self.now());
            let source = read.span().source;
            let discover_revision = read.name().revision.is_empty();
            let result = catch_unwind(AssertUnwindSafe(|| self.perform(&read, &handles)))
                .unwrap_or_else(|panic| Err(vortex_err!("read panicked: {}", panic_message(&*panic))));
            read.complete(result, self.now());
            let retired = {
                let mut queue = self.queue.lock();
                let (pending, _) = queue.files.get_mut(&source).unwrap();
                *pending -= 1;
                if *pending == 0 && matches!(handles.access.get(), Some(Ok(Access::Remote(_)))) {
                    // Keep a discovered revision across gaps between reads.
                    // Explicit revisions travel with each Read.
                    if !discover_revision { queue.files.remove(&source); }
                    std::mem::take(&mut *handles.idle.lock())
                } else {
                    Vec::new()
                }
            };
            // Closing a VFS handle can block.
            drop(retired);
            drop(handles);
            self.wake();
        }
    }

    fn perform(&self, read: &Taken<Engine>, handles: &Handles) -> VortexResult<Bytes> {
        let span = read.span();
        let open = |name| (self.open)(name)?.checked(name);
        // Discover local sharing once. The first open also primes DuckDB's
        // metadata cache before concurrent opens of the same revision.
        let access = handles.access.get_or_init(|| match open(read.name())? {
            File::Shared(file) => Ok(Access::Shared(file)),
            File::Exclusive(file, tag) => {
                handles.idle.lock().push(file);
                Ok(Access::Remote(tag))
            }
        }).as_ref().map_err(Clone::clone)?;
        let request = || {
            self.reads.fetch_add(1, Relaxed);
            self.bytes.fetch_add(span.len(), Relaxed);
            span.bytes.clone()
        };
        let revision = match access {
            Access::Shared(file) => return file(request()),
            Access::Remote(tag) => tag,
        };

        // Only reader threads check out cursors, so their number bounds
        // the pool. Never hold the idle lock across an open or read.
        let idle = handles.idle.lock().pop();
        let mut file = match idle {
            Some(file) => file,
            None => match open(Name { revision, ..read.name() })? {
                File::Exclusive(file, _) => file,
                File::Shared(_) => return Err(vortex_err!("file access changed since bind")),
            },
        };
        let bytes = file(request())?;
        handles.idle.lock().push(file);
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::mpsc::{self, Receiver};
    use std::thread::ThreadId;
    use std::time::Duration;

    use scandal_next::seam::Rows;
    use scandal_next_core::seam::{
        Ask, Failure, Frontier, Inputs, Kinds, Layout, Made, Node, Recipes, Region, Selection, Span,
        Standings, Step, Value, Work,
    };
    use scandal_next_core::{Config, Scan, Turned, Worker};

    use super::*;

    impl Device {
        /// A scan of the core itself, which a reader tells after every landing as it tells the
        /// bank's scans. Keep the target independent of the device and scan.
        fn scan<F: Frontier<Engine> + 'static>(
            &self, frontier: F, config: Config, notify: impl Fn(u64, bool) + Send + Sync + 'static,
        ) -> Arc<Scan<Engine, F>> {
            let scan = Arc::new(Scan::open(frontier, self.bank.budget().clone(), config));
            let weak = Arc::downgrade(&scan);
            Arc::make_mut(&mut self.pool.wakes.lock()).push(Arc::new(move || {
                if let Some(scan) = weak.upgrade() {
                    let workers = scan.take_wakes();
                    let host = scan.take_host_wake();
                    // A broken rescheduler must not kill the reader that
                    // owes another scan a refill.
                    if (workers != 0 || host)
                        && let Err(panic) = catch_unwind(AssertUnwindSafe(|| notify(workers, host)))
                    {
                        let msg = panic_message(&*panic);
                        scan.cancel(Failure::Format(vortex_err!("DuckDB wake panicked: {msg}")));
                    }
                }
            }));
            scan
        }

        /// After worker turns, output drain and cancellation too.
        fn wake(&self) { self.pool.wake(); }

        /// Physical attempts and requested bytes, including failed reads.
        fn counts(&self) -> (u64, u64) {
            (self.pool.reads.load(Relaxed), self.pool.bytes.load(Relaxed))
        }
    }

    // A single recipe that cannot run until every range has arrived.
    struct Script(Vec<(String, u8, Range<u64>)>);

    struct Decode(ThreadId);

    impl Recipes<Engine> for Decode {
        fn run(&self, _: u32, input: Inputs<'_, Engine>) -> VortexResult<Step> {
            assert_eq!(thread::current().id(), self.0);
            let bytes: Vec<u8> = input.bytes.iter().flat_map(|b| b.0.iter().copied()).collect();
            Ok(Step::Ready(Value::new(bytes), 0))
        }
    }

    impl Frontier<Engine> for Script {
        type Facts = u8;

        fn open(&self) -> (Range<u64>, u8) { (0..1, 0) }
        fn split(&self, _: &Region, _: u8, _: u64) -> (u8, u8) { unreachable!() }

        fn next(&self, _: &Region, phase: &mut u8, made: &[Made<'_, Engine>], _: &dyn Standings)
            -> Ask<Engine>
        {
            match *phase {
                0 => {
                    *phase = 1;
                    let mut layout = Layout::new(0, Node::root(b"device").id(), 0..1);
                    let spans: Vec<_> = self.0.iter().map(|(path, revision, range)| {
                        let revision = if *revision == 0 { &[][..] } else { std::slice::from_ref(revision) };
                        let name = Name { object: path.as_bytes(), revision };
                        Span::new(layout.source(name), range.clone())
                    }).collect();
                    layout.slot(Work::Emit, 0..1, &[], &spans);
                    Ask::Enter(layout.with(Box::new(Decode(thread::current().id()))))
                }
                1 => {
                    *phase = 2;
                    Ask::Slots(vec![(0, 0, Rows::all(0..1))])
                }
                _ if made.is_empty() => Ask::Wait,
                _ => Ask::Close(Rows::all(0..1), Some((0, 0))),
            }
        }
    }

    struct Driver {
        scan: Arc<Scan<Engine, Script>>,
        worker: Worker<<Engine as Kinds>::Scratch>,
        wakes: Receiver<(u64, bool)>,
    }

    // A timeout diagnoses a lost wake. No scan is polled while waiting.
    const WATCHDOG: Duration = Duration::from_secs(10);

    impl Driver {
        fn park(device: &Device, requests: Vec<(String, u8, Range<u64>)>) -> Self {
            let (tx, wakes) = mpsc::channel();
            let scan = device.scan(Script(requests), Config::default(), move |workers, host| {
                let _ = tx.send((workers, host));
            });
            let mut worker = Worker::new(0);
            // The bank submits in the turn that issues. No reader takes a read before the
            // worker is parked, so that every landing has an idle worker to wake.
            device.pool.queue.lock().held = true;
            loop {
                match scan.turn(&mut worker, &|| device.now()) {
                    Turned::Did => {}
                    Turned::Idle => break,
                    Turned::Done => panic!("ended before issue"),
                }
            }
            device.pool.queue.lock().held = false;
            device.pool.ready.notify_all();
            Self { scan, worker, wakes }
        }

        fn finish(mut self, device: &Device) -> Result<Vec<u8>, Failure<Engine>> {
            assert_eq!(self.wakes.recv_timeout(WATCHDOG).unwrap(), (1, false));
            assert_eq!(self.scan.recipes(), 0);
            loop {
                match self.scan.turn(&mut self.worker, &|| device.now()) {
                    Turned::Did => {}
                    Turned::Done => break,
                    // A racing refill may have used an issuer's slot by
                    // the time that issuer gets its turn.
                    Turned::Idle => assert_eq!(self.wakes.recv_timeout(WATCHDOG).unwrap(), (1, false)),
                }
                if let std::task::Poll::Ready(Some(result)) = self.scan.next(device.now()) {
                    return result.map(|batch| batch.value.downcast_ref::<Vec<u8>>().unwrap().clone());
                }
            }
            panic!("missing output")
        }
    }

    fn check_bank(device: Device) {
        // A returning reader can still hold a route and its backing charge
        // after the worker takes output. Join before auditing final release.
        let bank = device.bank.budget().clone();
        drop(device);
        let bank = bank.lock().unwrap();
        bank.audit().unwrap();
        assert_eq!((bank.taken(), bank.drawn()), (0, 0));
    }

    #[test]
    fn exclusive_reads_of_one_file_fill_sixteen_slots() {
        let opens = Arc::new(AtomicUsize::new(0));
        let count = opens.clone();
        struct OnClose(mpsc::Sender<()>);
        impl Drop for OnClose {
            fn drop(&mut self) { let _ = self.0.send(()); }
        }
        let (tx, closed) = mpsc::channel();
        let gate = Arc::new((Mutex::new(0_usize), Condvar::new()));
        let device = Device::with_opener(16, 4096, move |_| {
            let token = OnClose(tx.clone());
            let gate = gate.clone();
            count.fetch_add(1, Relaxed);
            Ok(File::Exclusive(Box::new(move |range| {
                let _live = &token;
                let mut arrived = gate.0.lock();
                *arrived += 1;
                let round_end = arrived.div_ceil(16) * 16;
                if *arrived == round_end { gate.1.notify_all(); }
                assert!(!gate.1.wait_while_for(&mut arrived, |n| *n < round_end, WATCHDOG).timed_out());
                drop(arrived);
                thread::sleep(Duration::from_millis(20));
                Ok(Bytes(vec![range.start as u8].into()))
            }), vec![1]))
        }).unwrap();
        let spans = (0..64).map(|i| ("http://test".into(), 1, i*2..i*2+1)).collect();
        let driver = Driver::park(&device, spans);
        assert_eq!(device.bank.budget().lock().unwrap().taken(), 16);
        let start = Instant::now();
        assert_eq!(driver.finish(&device).unwrap(), (0..128).step_by(2).collect::<Vec<_>>());
        eprintln!("64 exclusive reads in {:?}", start.elapsed());
        assert_eq!(opens.load(Relaxed), 16);
        for _ in 0..16 { closed.recv_timeout(WATCHDOG).unwrap(); }
        check_bank(device);
    }

    #[test]
    fn replacement_between_exclusive_opens_rejects_the_second_handle() {
        let (tx, rx) = mpsc::channel();
        let rx = Mutex::new(Some(rx));
        let device = Device::with_opener(2, 4096, move |_| {
            if let Some(rx) = rx.lock().take() {
                Ok(File::Exclusive(Box::new(move |_| {
                    rx.recv_timeout(WATCHDOG).unwrap();
                    Ok(Bytes(vec![1].into()))
                }), vec![1]))
            } else {
                tx.send(()).unwrap();
                Ok(File::Exclusive(Box::new(|_| panic!("read replacement")), vec![2]))
            }
        }).unwrap();
        let spans = vec![("remote".into(), 1, 0..1), ("remote".into(), 1, 2..3)];
        let driver = Driver::park(&device, spans);
        assert!(matches!(driver.finish(&device), Err(Failure::Format(e))
            if e.to_string().contains("object changed since bind: remote")));
        assert_eq!(device.counts(), (1, 1));
        check_bank(device);
    }

    #[test]
    fn first_observed_revision_survives_closing_idle_cursors() {
        let opens = AtomicUsize::new(0);
        let device = Device::with_opener(1, 4096, move |_| {
            let tag = if opens.fetch_add(1, Relaxed) == 0 { 1 } else { 2 };
            Ok(File::Exclusive(Box::new(move |_| Ok(Bytes(vec![tag].into()))), vec![tag]))
        }).unwrap();
        let read = || {
            let driver = Driver::park(&device, vec![("remote".into(), 0, 0..1)]);
            driver.finish(&device)
        };
        assert_eq!(read().unwrap(), [1]);
        assert!(matches!(read(), Err(Failure::Format(e))
            if e.to_string().contains("object changed since bind: remote")));
        check_bank(device);
    }

    #[test]
    fn shared_local_files_open_once_per_revision_and_return_exact_ranges() {
        let opens = Arc::new(AtomicUsize::new(0));
        let count = opens.clone();
        let device = Device::with_opener(8, 4096, move |name| {
            count.fetch_add(1, Relaxed);
            let tag = name.object.last().unwrap() ^ name.revision[0];
            Ok(File::Shared(Box::new(move |range| {
                let data: Vec<_> = range.map(|pos| tag ^ pos as u8).collect();
                Ok(Bytes(data.into()))
            })))
        }).unwrap();
        let mut expected = vec![];
        let mut requests = vec![];
        for i in 0..128 {
            let path = format!("/local/{i}");
            for rev in [1, 2] {
                for start in [4, 11] {
                    expected.extend([start, start + 1].map(|p| path.as_bytes().last().unwrap() ^ rev ^ p as u8));
                    requests.push((path.clone(), rev, start..start + 2));
                }
            }
        }
        let driver = Driver::park(&device, requests);
        let scan = driver.scan.clone();
        assert_eq!(driver.finish(&device).unwrap(), expected);
        assert_eq!(opens.load(Relaxed), 256);
        assert_eq!(device.counts(), (512, 1024));
        check_bank(device);
        assert!(scan.released());
    }

    #[test]
    fn short_error_open_failure_and_panic_settle_and_leave_reader_alive() {
        let device = Device::with_opener(1, 32, |name| {
            if name.object == b"missing" { return Err(vortex_err!("open failed")); }
            Ok(File::Shared(Box::new(|range| match range.start {
                0 => Ok(Bytes(vec![1].into())),
                2 => Err(vortex_err!("read failed")),
                4 => panic!("store panic"),
                _ => Ok(Bytes(vec![7, 8].into())),
            })))
        }).unwrap();
        for (path, start, message) in [
            ("file", 0, ""), ("file", 2, "read failed"), ("missing", 0, "open failed"),
            ("file", 4, "store panic"), ("file", 6, ""),
        ] {
            let driver = Driver::park(&device, vec![(path.into(), 1, start..start + 2)]);
            match driver.finish(&device) {
                Err(Failure::Short(span)) if path == "file" && start == 0 => assert_eq!(span.bytes, 0..2),
                Err(Failure::Format(e)) if !message.is_empty() => assert!(e.to_string().contains(message)),
                Ok(bytes) if start == 6 => assert_eq!(bytes, [7, 8]),
                other => panic!("unexpected result for {path} at {start}: {other:?}"),
            }
        }
        check_bank(device);
    }

    // Hold every read inside the store until the test releases it.
    fn delayed(slots: usize) -> (Device, Receiver<ThreadId>, Arc<(Mutex<bool>, Condvar)>) {
        let (tx, rx) = mpsc::channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let delay = gate.clone();
        let device = Device::with_opener(slots, 32, move |_| {
            let delay = delay.clone();
            let tx = tx.clone();
            Ok(File::Shared(Box::new(move |range| {
                tx.send(thread::current().id()).unwrap();
                let mut ready = delay.0.lock();
                assert!(!delay.1.wait_while_for(&mut ready, |ready| !*ready, WATCHDOG).timed_out());
                Ok(Bytes(vec![range.start as u8].into()))
            })))
        }).unwrap();
        (device, rx, gate)
    }

    #[test]
    fn shutdown_drains_issued_reads_before_closing_files() {
        let (tx, rx) = mpsc::channel();
        let device = Device::with_opener(1, 32, move |_| {
            let file = Arc::new(());
            tx.send(Arc::downgrade(&file)).unwrap();
            Ok(File::Shared(Box::new(move |_| {
                assert_eq!(Arc::strong_count(&file), 1);
                Ok(Bytes(vec![0].into()))
            })))
        }).unwrap();
        let driver = Driver::park(&device, vec![("local".into(), 1, 0..1)]);
        let bank = device.bank.budget().clone();
        drop(device);
        let file = rx.recv_timeout(WATCHDOG).unwrap();
        assert!(file.upgrade().is_none());
        assert_eq!(driver.wakes.recv_timeout(WATCHDOG).unwrap(), (1, false));
        assert_eq!(driver.scan.transfers(), 1);
        driver.scan.cancel(Failure::Lost(0..1));
        assert!(driver.scan.released());
        assert_eq!(bank.lock().unwrap().drawn(), 0);
    }

    #[test]
    fn slow_store_fills_slots_and_reuses_threads() {
        let (device, rx, gate) = delayed(4);
        let spans = (0..24).map(|i| ("http://test".into(), 1, i*2..i*2+1)).collect();
        let driver = Driver::park(&device, spans);
        let threads: HashSet<_> = (0..4).map(|_| rx.recv_timeout(WATCHDOG).unwrap()).collect();
        assert_eq!(threads.len(), 4);
        assert!(!threads.contains(&thread::current().id()));
        assert!(driver.wakes.try_recv().is_err());
        *gate.0.lock() = true;
        gate.1.notify_all();
        assert_eq!(driver.finish(&device).unwrap(), (0..48).step_by(2).collect::<Vec<_>>());
        let rest: Vec<_> = rx.try_iter().collect();
        assert_eq!(rest.len(), 20);
        assert!(rest.iter().all(|id| threads.contains(id)));
        check_bank(device);
    }

    #[test]
    fn a_panicking_wake_target_cannot_strand_a_peer_on_the_same_reader() {
        let (device, rx, gate) = delayed(1);
        let (tx, permits) = mpsc::channel();
        let first = device.scan(
            Script(vec![("one".into(), 1, 1..2)]),
            Config { workers: 2, ..Config::default() },
            move |mask, host| {
                tx.send((mask, host)).unwrap();
                panic!("reschedule failed");
            },
        );
        let mut worker = Worker::new(1);
        loop {
            match first.turn(&mut worker, &|| device.now()) {
                Turned::Did => {}
                Turned::Idle => break,
                Turned::Done => panic!("no read"),
            }
        }
        rx.recv_timeout(WATCHDOG).unwrap();
        let peer = Driver::park(&device, vec![("two".into(), 1, 3..4)]);
        assert_eq!(device.bank.budget().lock().unwrap().taken(), 1);
        *gate.0.lock() = true;
        gate.1.notify_all();
        assert_eq!(permits.recv_timeout(WATCHDOG).unwrap(), (2, false));
        rx.recv_timeout(WATCHDOG).unwrap();
        assert_eq!(peer.finish(&device).unwrap(), [3]);
        check_bank(device);
        assert!(first.released());
    }

    #[test]
    fn cancellation_in_flight_refills_the_other_scan_without_a_host_turn() {
        let (device, rx, gate) = delayed(1);
        let a = Driver::park(&device, vec![("a".into(), 1, 0..1)]);
        rx.recv_timeout(WATCHDOG).unwrap();
        let b = Driver::park(&device, vec![("b".into(), 1, 5..6)]);
        assert_eq!(device.bank.budget().lock().unwrap().taken(), 1);
        a.scan.cancel(Failure::Lost(0..1));
        assert!(!a.scan.released());
        device.wake();
        assert_eq!(a.wakes.recv_timeout(WATCHDOG).unwrap(), (1, true));
        *gate.0.lock() = true;
        gate.1.notify_all();
        rx.recv_timeout(WATCHDOG).unwrap();
        assert!(a.scan.released());
        assert_eq!(b.finish(&device).unwrap(), [5]);
        check_bank(device);
    }
}

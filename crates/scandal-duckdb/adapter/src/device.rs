// SPDX-License-Identifier: Apache-2.0

//! One device and bank per DuckDB query: a device opens files through the
//! client context of its query, so the scans of other queries cannot read
//! through it, and each query has a ledger of its own. Pipeline workers step
//! their scans and do all decoding. Blocking readers open
//! files and share local reads with idle pipeline tasks. After every
//! landing a reader tells the scans of the bank, which only wakes DuckDB
//! tasks and never runs a turn. Drop joins the pool and closes the files
//! before DuckDB can retire its client context.
//!
//! Shares handle safety checks with native_io::file_system.

use std::collections::HashMap;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
#[cfg(test)]
use std::thread;
use std::time::Instant;

#[cfg(test)]
use parking_lot::Condvar;
use parking_lot::Mutex;
use scandal::sync::WaitQueue;
use scandal_next_io::{Packet, Readers, Transfer};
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
    Pinned(FileRead),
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
    Pinned(FileRead),
    Shared(FileRead),
    Remote(Vec<u8>),
}

#[derive(Default)]
struct Handles {
    access: OnceLock<VortexResult<Access>>,
    idle: Mutex<Vec<Cursor>>,
}

type Open = dyn Fn(Name<'_>) -> VortexResult<File> + Send + Sync;

/// The device of each running query, for every scan of it.
static QUERIES: Mutex<Vec<((u64, u64), Weak<Device>)>> = Mutex::new(Vec::new());

pub(crate) struct Device {
    bank: Arc<Bank>,
    pool: Arc<Pool>,
    readers: Readers<Read<Engine>>,
    pub(crate) progress: WaitQueue,
}

struct Pool {
    epoch: Instant,
    // Queued and executing reads, including refills before their issuer retires.
    files: Mutex<HashMap<Source, (usize, Arc<Handles>)>>,
    #[cfg(test)]
    held: (Mutex<bool>, Condvar),
    open: Box<Open>,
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
                    Ok(File::Pinned(Box::new(move |range| pinned.lock()(range))))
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
            files: Mutex::default(),
            #[cfg(test)]
            held: Default::default(),
            open: Box::new(open),
            reads: 0.into(),
            bytes: 0.into(),
        });
        // A scan may outlive the client context that owns the opener.
        let progress = WaitQueue::new();
        let wake = progress.clone();
        let worker = pool.clone();
        let readers = Readers::new(slots,
            move |read, _| Ok(worker.read(read)),
            move |_| { wake.notify_one(); },
        ).starting_at(slots);
        let send = readers.submitter();
        let submit = Arc::downgrade(&pool);
        let bank = Bank::new(memory, slots, move |reads| {
            if let Some(pool) = submit.upgrade() { send(pool.packets(reads)); }
        });
        Ok(Self { bank, pool, readers, progress })
    }

    pub(crate) fn try_read(&self) -> bool { self.readers.try_read(None) }

    /// All scans sharing this bank use its clock and file namespace.
    pub(crate) fn bank(&self) -> Arc<Bank> { Arc::clone(&self.bank) }

    pub(crate) fn now(&self) -> u64 { self.pool.now() }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.readers.shutdown();
        // The bank outlives the device while a scan holds it. Its files do not.
        let files = std::mem::take(&mut *self.pool.files.lock());
        drop(files);
    }
}

impl Pool {
    fn now(&self) -> u64 { self.epoch.elapsed().as_nanos().try_into().unwrap_or(u64::MAX) }

    fn packets(&self, reads: Vec<Read<Engine>>) -> Vec<Packet<Read<Engine>>> {
        let mut files = self.files.lock();
        reads.into_iter().map(|job| {
            let (pending, handles) = files.entry(job.span().source).or_default();
            *pending += 1;
            // Only the concrete, parallel-safe DuckDB local handle can
            // run on a pipeline task. Discovery and all VFS cursors stay off it.
            let local = matches!(handles.access.get(), Some(Ok(Access::Shared(_))));
            Packet { bytes: job.span().len(), job, local }
        }).collect()
    }

    fn read(&self, read: Read<Engine>) -> Option<Transfer> {
        #[cfg(test)]
        self.held.1.wait_while(&mut self.held.0.lock(), |held| *held);
        let handles = self.files.lock()[&read.span().source].1.clone();
        let source = read.span().source;
        let discover_revision = read.name().revision.is_empty();
        let transfer = if read.wanted() {
            let start = self.now();
            let read = read.take(start);
            let result = catch_unwind(AssertUnwindSafe(|| self.perform(&read, &handles)))
                .unwrap_or_else(|panic| Err(vortex_err!("read panicked: {}", panic_message(&*panic))));
            let end = self.now();
            read.complete(result, end);
            Some(Transfer { start, end })
        } else {
            drop(read);
            None
        };
        let retired = {
            let mut files = self.files.lock();
            let (pending, _) = files.get_mut(&source).unwrap();
            *pending -= 1;
            if *pending == 0 && matches!(handles.access.get(), Some(Ok(Access::Remote(_)))) {
                // Keep a discovered revision across gaps between reads.
                // Explicit revisions travel with each Read.
                if !discover_revision { files.remove(&source); }
                std::mem::take(&mut *handles.idle.lock())
            } else {
                Vec::new()
            }
        };
        // Closing a VFS handle can block.
        drop(retired);
        drop(handles);
        transfer
    }

    fn perform(&self, read: &Taken<Engine>, handles: &Handles) -> VortexResult<Bytes> {
        let span = read.span();
        let open = |name| (self.open)(name)?.checked(name);
        // Discover local sharing once. The first open also primes DuckDB's
        // metadata cache before concurrent opens of the same revision.
        let access = handles.access.get_or_init(|| match open(read.name())? {
            File::Shared(file) => Ok(Access::Shared(file)),
            File::Pinned(file) => Ok(Access::Pinned(file)),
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
            Access::Shared(file) | Access::Pinned(file) => return file(request()),
            Access::Remote(tag) => tag,
        };

        // Only reader threads check out cursors, so their number bounds
        // the pool. Never hold the idle lock across an open or read.
        let idle = handles.idle.lock().pop();
        let mut file = match idle {
            Some(file) => file,
            None => match open(Name { revision, ..read.name() })? {
                File::Exclusive(file, _) => file,
                File::Shared(_) | File::Pinned(_) => return Err(vortex_err!("file access changed since bind")),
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

    use scandal::FieldOrdinal;
    use scandal_next::fields::Path;
    use scandal_next::plan::{Children, ColumnPlan, Plan, Span};
    use scandal_next::scan::{Config, Progress, Query, Scan, Wanted, Worker};
    use scandal_next::seam::Object;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_array::{ExecutionCtx, IntoArray};

    use super::*;

    impl Device {
        /// Physical attempts and requested bytes, including failed reads.
        fn counts(&self) -> (u64, u64) {
            (self.pool.reads.load(Relaxed), self.pool.bytes.load(Relaxed))
        }
    }

    /// A scan of one page that needs every range before it is decoded.
    struct Driver { scan: Scan, worker: Worker, wakes: Receiver<()> }

    // A timeout diagnoses a lost wake. No scan is polled while waiting.
    const WATCHDOG: Duration = Duration::from_secs(10);

    impl Driver {
        fn park(device: &Device, requests: Vec<(String, u8, Range<u64>)>) -> Self {
            Self::notified(device, requests, || {})
        }

        fn notified(device: &Device, requests: Vec<(String, u8, Range<u64>)>, after: impl Fn() + Send + Sync + 'static) -> Self {
            let (tx, wakes) = mpsc::channel();
            let mut objects: Vec<Object> = vec![];
            let spans: Vec<_> = requests.into_iter().map(|(path, revision, range)| {
                let named = Object { name: path.into(), revision: if revision == 0 { vec![] } else { vec![revision] } };
                let object = objects.iter().position(|object| *object == named).unwrap_or_else(|| { objects.push(named); objects.len() - 1 });
                Span { object: object as u32, offset: range.start, len: (range.end - range.start) as u32 }
            }).collect();
            let rows = spans.iter().map(|span| u64::from(span.len)).sum();
            let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
            let root = DType::Struct(StructFields::new(["bytes"].into(), vec![dtype.clone()]), Nullability::NonNullable);
            let host = thread::current().id();
            let page = ColumnPlan::array(rows, dtype, spans, move |parts| {
                assert_eq!(thread::current().id(), host);
                Ok(PrimitiveArray::from_iter(parts.flat_map(|part| part.iter().copied())).into_array())
            });
            let plan = Plan::group(rows, root.clone(), Children::resident(vec![Arc::new(page)])).unwrap();
            let query = Query {
                rows: None, filter: None, ordered: true, wanted: Wanted::All,
                emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
            };
            let notify = Arc::new(move || { let _ = tx.send(()); after() });
            let config = Config {
                engine: scandal_next::scan::Engine::Cursor, bank: Some(device.bank()), objects, notify,
                ..Config::new(scandal::session::new_scan_session())
            };
            let scan = Scan::open(Arc::new(plan), query, config).unwrap();
            let mut worker = scan.worker();
            // The bank submits in the step that issues. No reader takes a read before the
            // worker is parked, so that every landing has an idle worker to wake.
            *device.pool.held.0.lock() = true;
            loop {
                match worker.step(|| device.now(), 0).unwrap() {
                    Progress::Continue => {}
                    Progress::Idle => break,
                    _ => panic!("ended before issue"),
                }
            }
            *device.pool.held.0.lock() = false;
            device.pool.held.1.notify_all();
            Self { scan, worker, wakes }
        }

        fn finish(mut self, device: &Device) -> VortexResult<Vec<u8>> {
            loop {
                match self.worker.step(|| device.now(), 0)? {
                    Progress::Output(batch) => {
                        let array = batch.array.execute::<StructArray>(&mut ExecutionCtx::new(scandal::session::new_scan_session()))?;
                        let bytes = array.unmasked_field(0).clone();
                        let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
                        return Ok(bytes.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u8>().to_vec())
                    }
                    Progress::Idle => self.wakes.recv_timeout(WATCHDOG).expect("a lost wake"),
                    Progress::Done => panic!("missing output"),
                    _ => {}
                }
            }
        }
    }

    fn check_bank(device: Device) {
        // A returning reader can still hold a route and its backing charge
        // after the worker takes output. Join before auditing final release.
        let bank = device.bank.budget().clone();
        drop(device);
        let bank = bank.lock().unwrap();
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
        assert!(driver.finish(&device).is_err_and(|e| e.to_string().contains("object changed since bind: remote")));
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
        assert!(read().is_err_and(|e| e.to_string().contains("object changed since bind: remote")));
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
        assert_eq!(driver.finish(&device).unwrap(), expected);
        assert_eq!(opens.load(Relaxed), 256);
        assert_eq!(device.counts(), (512, 1024));
        check_bank(device);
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
            ("file", 0, "Short"), ("file", 2, "read failed"), ("missing", 0, "open failed"),
            ("file", 4, "store panic"), ("file", 6, ""),
        ] {
            let driver = Driver::park(&device, vec![(path.into(), 1, start..start + 2)]);
            match driver.finish(&device) {
                Err(e) if !message.is_empty() => assert!(e.to_string().contains(message), "{e}"),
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
        driver.wakes.recv_timeout(WATCHDOG).unwrap();
        drop(driver);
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
        let first = Driver::notified(&device, vec![("one".into(), 1, 1..2)], || panic!("reschedule failed"));
        rx.recv_timeout(WATCHDOG).unwrap();
        let peer = Driver::park(&device, vec![("two".into(), 1, 3..4)]);
        assert_eq!(device.bank.budget().lock().unwrap().taken(), 1);
        *gate.0.lock() = true;
        gate.1.notify_all();
        first.wakes.recv_timeout(WATCHDOG).unwrap();
        assert_eq!(peer.finish(&device).unwrap(), [3]);
        drop(first);
        check_bank(device);
    }

    #[test]
    fn cancellation_in_flight_frees_the_slot_for_the_other_scan() {
        let (device, rx, gate) = delayed(1);
        let a = Driver::park(&device, vec![("a".into(), 1, 0..1)]);
        rx.recv_timeout(WATCHDOG).unwrap();
        let b = Driver::park(&device, vec![("b".into(), 1, 5..6)]);
        assert_eq!(device.bank.budget().lock().unwrap().taken(), 1);
        a.scan.cancel(vortex_err!("cancelled"));
        a.wakes.recv_timeout(WATCHDOG).unwrap();
        *gate.0.lock() = true;
        gate.1.notify_all();
        assert_eq!(b.finish(&device).unwrap(), [5]);
        drop(a);
        check_bank(device);
    }
}

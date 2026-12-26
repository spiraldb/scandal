// SPDX-License-Identifier: Apache-2.0

//! One device and bank per DuckDB query. Pipeline workers call Scan::turn,
//! submit its reads here and do all decoding. A fixed pool of blocking
//! readers opens files, reads, lands results and submits the bank's refills.
//! Both paths drain the core's wake bits. The callback only deposits permits
//! for DuckDB tasks (including a permit racing with park), never runs a turn.
//! Drop joins the pool before DuckDB can retire its client context.
//!
//! Mount as a child of native_io::file_system to reuse its handle safety checks.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Instant;

use parking_lot::{Condvar, Mutex};
use scandal::io::ByteRead;
use scandal_next::seam::{Bytes, Engine};
use scandal_next_core::seam::{Failure, Frontier, Name, Read, Source};
use scandal_next_core::{Bank, Budget, Config, Scan};
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::Alignment;
use vortex::error::{VortexResult, vortex_err};
use vortex::session::VortexSession;

use super::{ClientContextPtr, FsFile, SharedLocalFsFile};
use crate::native_io::panic_message;
use crate::{DuckDbAllocator, cpp};

type File = Box<dyn Fn(Range<u64>) -> VortexResult<Bytes> + Send + Sync>;
type Open = dyn Fn(Name<'_>) -> VortexResult<File> + Send + Sync;
type Wake = Arc<dyn Fn() + Send + Sync>;

pub(crate) struct Device {
    bank: Budget<Engine>,
    pool: Arc<Pool>,
    readers: Vec<thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Queue {
    reads: VecDeque<Read<Engine>>,
    closing: bool,
}

struct Pool {
    epoch: Instant,
    queue: Mutex<Queue>,
    ready: Condvar,
    open: Box<Open>,
    files: Mutex<HashMap<Source, Arc<OnceLock<VortexResult<File>>>>>,
    wakes: Mutex<Arc<Vec<Wake>>>,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl Device {
    /// A name is the DuckDB path and a strong version tag, or for local
    /// files the little-endian (dev, ino, len, mtime_us) from the bind handle.
    /// An empty revision pins the first open for this query only.
    ///
    /// # Safety
    /// DuckDB must keep the client context live until Device::drop returns
    /// on a host thread. Reader threads are joined before the handles close.
    pub(crate) unsafe fn new(
        context: cpp::duckdb_client_context, session: VortexSession, slots: usize, memory: usize,
    ) -> VortexResult<Self> {
        let context = ClientContextPtr(context);
        Self::with_opener(slots, memory, move |name| Self::open(&context, &session, name))
    }

    fn open(context: &ClientContextPtr, session: &VortexSession, name: Name<'_>) -> VortexResult<File> {
        let path = std::str::from_utf8(name.object)
            .map_err(|error| vortex_err!("invalid DuckDB file name: {error}"))?;
        let file = FsFile::open(context.0, path)?;
        if !name.revision.is_empty() {
            let matches = if let Some(id) = file.local_stats()? {
                name.revision == [
                    id.dev.to_le_bytes(), id.ino.to_le_bytes(),
                    id.len.to_le_bytes(), id.mtime_us.to_le_bytes(),
                ].concat()
            } else {
                file.version()?.as_ref().and_then(|v| v.validators())
                    .and_then(|v| v.etag()).map(str::as_bytes) == Some(name.revision)
            };
            if !matches { return Err(vortex_err!("object changed since bind: {path}")); }
        }
        match SharedLocalFsFile::try_from_fs_file(file) {
            Ok(local) => {
                let allocator = DuckDbAllocator::for_read(session.allocator());
                Ok(Box::new(move |range| {
                    let result = local.read_at(&allocator, Self::request(range)?)?;
                    Ok(Bytes(result.bytes.unwrap_host()))
                }))
            }
            Err(file) => {
                // An httpfs or custom VFS handle can own mutable cursor
                // state. Only this file is exclusive, never the whole store.
                let file = Mutex::new(file);
                let session = session.clone();
                Ok(Box::new(move |range| {
                    let result = file.lock().read(&session, Self::request(range)?)?;
                    Ok(Bytes(result.bytes.unwrap_host()))
                }))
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
        let mut device = Self {
            bank: Arc::new(std::sync::Mutex::new(Bank::new(memory, slots))),
            pool: Arc::new(Pool {
                epoch: Instant::now(),
                queue: Mutex::default(),
                ready: Condvar::new(),
                open: Box::new(open),
                files: Mutex::default(),
                wakes: Mutex::default(),
                reads: 0.into(),
                bytes: 0.into(),
            }),
            readers: Vec::with_capacity(slots),
        };
        for _ in 0..slots {
            let pool = device.pool.clone();
            let reader = thread::Builder::new().name("scandal-read".into()).spawn(move || pool.run())?;
            device.readers.push(reader);
        }
        Ok(device)
    }

    /// All scans sharing this bank use its clock and file namespace.
    /// Keep the notification target independent of the device and scan.
    pub(crate) fn scan<F: Frontier<Engine> + 'static>(
        &self, frontier: F, config: Config, notify: impl Fn(u64, bool) + Send + Sync + 'static,
    ) -> Arc<Scan<Engine, F>> {
        let scan = Arc::new(Scan::open(frontier, self.bank.clone(), config));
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

    pub(crate) fn now(&self) -> u64 { self.pool.now() }

    pub(crate) fn submit(&self, reads: Vec<Read<Engine>>) { self.pool.submit(reads); }

    /// Call after worker turns, output drain and cancellation too.
    pub(crate) fn wake(&self) { self.pool.wake(); }

    /// Physical attempts and requested bytes, including failed reads.
    pub(crate) fn counts(&self) -> (u64, u64) {
        (self.pool.reads.load(Relaxed), self.pool.bytes.load(Relaxed))
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.pool.queue.lock().closing = true;
        self.pool.ready.notify_all();
        for reader in self.readers.drain(..) {
            drop(reader.join());
        }
    }
}

impl Pool {
    fn now(&self) -> u64 { self.epoch.elapsed().as_nanos().try_into().unwrap_or(u64::MAX) }

    fn submit(&self, reads: Vec<Read<Engine>>) {
        let count = reads.len();
        if count == 0 { return; }
        self.queue.lock().reads.extend(reads);
        for _ in 0..count { self.ready.notify_one(); }
    }

    // A completion can change several gates, even on cancellation. Read
    // carries no public origin. Inspect each registered gate once per event.
    fn wake(&self) {
        let wakes = self.wakes.lock().clone();
        for wake in wakes.iter() { wake(); }
    }

    fn take(&self) -> Option<Read<Engine>> {
        let mut queue = self.queue.lock();
        while queue.reads.is_empty() && !queue.closing {
            self.ready.wait(&mut queue);
        }
        queue.reads.pop_front()
    }

    fn run(&self) {
        while let Some(read) = self.take() {
            let result = catch_unwind(AssertUnwindSafe(|| self.perform(&read)))
                .unwrap_or_else(|panic| Err(vortex_err!("read panicked: {}", panic_message(&*panic))));
            self.submit(read.complete(result, self.now()));
            self.wake();
        }
    }

    fn perform(&self, read: &Read<Engine>) -> VortexResult<Bytes> {
        let span = read.span();
        // Publish an empty cell before opening. A slow open blocks only
        // readers of this exact (object, revision).
        let cell = self.files.lock().entry(span.source).or_default().clone();
        let file = cell.get_or_init(|| (self.open)(read.name())).as_ref().map_err(Clone::clone)?;
        self.reads.fetch_add(1, Relaxed);
        self.bytes.fetch_add(span.len(), Relaxed);
        file(span.bytes.clone())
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
        Ask, Inputs, Kinds, Layout, Made, Node, Recipes, Region, Selection, Span,
        Standings, Step, Value, Work,
    };
    use scandal_next_core::{Turned, Worker};

    use super::*;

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
                        let name = Name { object: path.as_bytes(), revision: &[*revision] };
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
        fn park(device: &Device, requests: Vec<(String, u8, Range<u64>)>) -> (Self, Vec<Read<Engine>>) {
            let (tx, wakes) = mpsc::channel();
            let scan = device.scan(Script(requests), Config::default(), move |workers, host| {
                let _ = tx.send((workers, host));
            });
            let mut worker = Worker::new(0);
            let mut batch = vec![];
            loop {
                match scan.turn(&mut worker, &|| device.now()) {
                    Turned::Did => {}
                    Turned::Reads(reads) => batch.extend(reads),
                    Turned::Idle => return (Self { scan, worker, wakes }, batch),
                    Turned::Done => panic!("ended before issue"),
                }
            }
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
                    Turned::Reads(reads) => device.submit(reads),
                }
                if let std::task::Poll::Ready(Some(result)) = self.scan.next() {
                    return result.map(|batch| batch.value.downcast_ref::<Vec<u8>>().unwrap().clone());
                }
            }
            panic!("missing output")
        }
    }

    fn check_bank(device: Device) {
        // A returning reader can still hold a route and its backing charge
        // after the worker takes output. Join before auditing final release.
        let bank = device.bank.clone();
        drop(device);
        let bank = bank.lock().unwrap();
        bank.audit().unwrap();
        assert_eq!((bank.taken(), bank.drawn()), (0, 0));
    }

    #[test]
    fn many_files_once_per_revision_and_exact_ranges() {
        let opens = Arc::new(AtomicUsize::new(0));
        let count = opens.clone();
        let device = Device::with_opener(8, 4096, move |name| {
            count.fetch_add(1, Relaxed);
            let tag = name.object.last().unwrap() ^ name.revision[0];
            Ok(Box::new(move |range| {
                let data: Vec<_> = range.map(|pos| tag ^ pos as u8).collect();
                Ok(Bytes(data.into()))
            }))
        }).unwrap();
        let mut expected = vec![];
        let mut requests = vec![];
        for i in 0..128 {
            let path = format!("s3://bucket/{i}");
            for rev in [1, 2] {
                for start in [4, 11] {
                    expected.extend([start, start + 1].map(|p| path.as_bytes().last().unwrap() ^ rev ^ p as u8));
                    requests.push((path.clone(), rev, start..start + 2));
                }
            }
        }
        let (driver, reads) = Driver::park(&device, requests);
        assert_eq!(reads.len(), 8);
        device.submit(reads);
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
            Ok(Box::new(|range| match range.start {
                0 => Ok(Bytes(vec![1].into())),
                2 => Err(vortex_err!("read failed")),
                4 => panic!("store panic"),
                _ => Ok(Bytes(vec![7, 8].into())),
            }))
        }).unwrap();
        for (path, start, message) in [
            ("file", 0, ""), ("file", 2, "read failed"), ("missing", 0, "open failed"),
            ("file", 4, "store panic"), ("file", 6, ""),
        ] {
            let (driver, reads) = Driver::park(&device, vec![(path.into(), 1, start..start + 2)]);
            device.submit(reads);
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
            Ok(Box::new(move |range| {
                tx.send(thread::current().id()).unwrap();
                let mut ready = delay.0.lock();
                assert!(!delay.1.wait_while_for(&mut ready, |ready| !*ready, WATCHDOG).timed_out());
                Ok(Bytes(vec![range.start as u8].into()))
            }))
        }).unwrap();
        (device, rx, gate)
    }

    #[test]
    fn shutdown_drains_issued_reads_before_closing_files() {
        let (tx, rx) = mpsc::channel();
        let device = Device::with_opener(1, 32, move |_| {
            let file = Arc::new(());
            tx.send(Arc::downgrade(&file)).unwrap();
            Ok(Box::new(move |_| {
                assert_eq!(Arc::strong_count(&file), 1);
                Ok(Bytes(vec![0].into()))
            }))
        }).unwrap();
        let (driver, reads) = Driver::park(&device, vec![("local".into(), 1, 0..1)]);
        let bank = device.bank.clone();
        device.submit(reads);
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
        let (driver, reads) = Driver::park(&device, spans);
        device.submit(reads);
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
                Turned::Reads(reads) => device.submit(reads),
                Turned::Idle => break,
                Turned::Done => panic!("no read"),
            }
        }
        rx.recv_timeout(WATCHDOG).unwrap();
        let (peer, reads) = Driver::park(&device, vec![("two".into(), 1, 3..4)]);
        assert!(reads.is_empty());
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
        let (a, reads) = Driver::park(&device, vec![("a".into(), 1, 0..1)]);
        device.submit(reads);
        rx.recv_timeout(WATCHDOG).unwrap();
        let (b, none) = Driver::park(&device, vec![("b".into(), 1, 5..6)]);
        assert!(none.is_empty());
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

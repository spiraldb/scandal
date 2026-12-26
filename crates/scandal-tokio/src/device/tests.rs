mod count;
use super::*;
use std::io::Write;
use std::sync::{Mutex, mpsc};
use std::time::Duration;
use object_store::memory::InMemory;
use object_store::ObjectStoreExt;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use scandal_next_core::{Bank, Estimate, Link, fetch::{Reads, Waiter}, seam::{Kinds, Selection, Failure}};
use tempfile::NamedTempFile;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct Test;
impl Kinds for Test {
    type Selection = Test;
    type Error = Error;
    type Bytes = Data;
}
impl Selection for Test {
    fn all(_: Range<u64>) -> Self { unreachable!() }
    fn count(&self) -> u64 { unreachable!() }
    fn first(&self, _: u64) -> Self { unreachable!() }
    fn clip(&self, _: &Range<u64>) -> Self { unreachable!() }
    fn meets(&self, _: &Range<u64>) -> bool { unreachable!() }
    fn and(&self, _: &Self) -> Self { unreachable!() }
}
impl Waiter for Test {
    fn live(&self) -> bool { true }
}
fn core() -> Reads<Test, Test> {
    let mut bank = Bank::new(usize::MAX, 128);
    let id = bank.open();
    Reads::new(Arc::new(Mutex::new(bank)), id, Link::new(Estimate { latency_ns: 0, bytes_per_s: 1 }))
}
fn source(rev: u8) -> Source { Source::new(&[1], &[rev]) }

#[test]
fn files_pin_revisions_slice_reuse_and_settle_once() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"abcdefgh").unwrap();
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [(source(1), file.reopen().unwrap())], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    drop(file);
    let mut c = core();
    let asks = [(1,0..2), (1,6..10), (2,0..2)];
    dev.submit_flights(c.issue(asks.map(|(r,b)| (Span::new(source(r), b),Test)), |_| false, 0));
    let packet = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(packet.len(), 3);
    let ptr = packet.results[0].result.as_ref().unwrap().as_ref().as_ptr();
    for (read,l) in packet {
        assert!(l.now_ns > 0);
        c.land(read, l.result, l.now_ns);
    }
    let mut answers = c.ready().map(|(_,r)| r);
    let data = answers.next().unwrap().unwrap();
    assert_eq!(data.as_ref(), b"ab");
    assert_eq!(data.as_ref().as_ptr(), ptr);
    assert!(matches!(answers.next(), Some(Err(Failure::Short(_)))));
    assert!(matches!(answers.next(), Some(Err(Failure::Format(_)))));
    assert!(answers.next().is_none());
    drop(answers);
    drop(data);
    drop(c);
    let mut c = core();
    dev.submit_flights(c.issue([(Span::new(source(1), 2..4),Test)], |_| false, 0));
    let packet = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let data = packet.results[0].result.as_ref().unwrap();
    assert_eq!(data.as_ref(), b"cd");
    assert_eq!(data.as_ref().as_ptr(), ptr);
    drop(packet);
    assert!(matches!(c.ready().next(), Some((_, Err(Failure::Dropped(_))))));
    assert_eq!(c.ready().count(), 0);
}

#[test]
fn queued_local_work_stops_at_scan_end() {
    let (send, rx) = mpsc::channel();
    let (gate, wait) = mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    let dev = Local::new(1, [], Instant::now(), move |p: Packet<Flight>| {
        send.send(p).unwrap();
        let _ = wait.lock().unwrap().recv();
    }).unwrap();
    let mut c = core();
    for r in 0..2 {
        dev.submit_flights(c.issue([(Span::new(source(r), 0..1),Test)], |_| false, 0));
    }
    let first = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(first.results[0].result, Err(Error::Missing)));
    drop(dev);
    drop(gate);
    let last = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(last.results[0].result, Err(Error::Cancelled)));
    assert!(rx.recv_timeout(Duration::from_secs(5)).is_err());
}

async fn store() -> (Arc<count::Count>, ObjectMeta) {
    let store = InMemory::new();
    let path = "test".into();
    store.put(&path, Bytes::from(vec![42; 256]).into()).await.unwrap();
    let meta = store.head(&path).await.unwrap();
    let mut config = ThrottleConfig::default();
    config.wait_get_per_call = Duration::from_millis(30);
    (Arc::new(count::Count { inner: Arc::new(ThrottledStore::new(store, config)),
        gets: 0.into(), stop: Mutex::new(None) }), meta)
}

fn wave(c: &mut Reads<Test,Test>) -> Vec<Flight> {
    let v = c.issue((0..64).map(|i| (Span::new(source(1), 2*i..2*i+1),Test)), |_| false, 0);
    assert_eq!(v.len(), 64);
    v
}

#[tokio::test(start_paused = true)]
async fn independent_gets_share_one_latency_and_check_revision() {
    let (store, meta) = store().await;
    let mut stale = meta.clone();
    stale.e_tag = Some("wrong".into());
    let (send, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let dev = Remote::new(Handle::current(), store, [(source(1),meta),(source(2),stale)],
        Instant::now(), move |p: Packet<Flight>| send.send(p).unwrap());
    let mut c = core();
    let mut reads = wave(&mut c);
    reads.extend(c.issue([(Span::new(source(2),0..1),Test),(Span::new(source(1),254..300),Test)], |_| false, 0));
    dev.submit_flights(reads);
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    tokio::time::advance(Duration::from_millis(32)).await;
    let mut counts = [0;3];
    for _ in 0..10 {
        tokio::task::yield_now().await;
        while let Ok(packet) = rx.try_recv() {
            for (read,l) in packet { c.land(read, l.result, l.now_ns); }
        }
    }
    for (_,r) in c.ready() {
        match r {
            Ok(data) => { assert_eq!(data.as_ref(), &[42]); counts[0]+=1; }
            Err(Failure::Short(_)) => counts[1]+=1,
            Err(Failure::Format(_)) => counts[2]+=1,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(counts, [64,1,1]);
}

#[test]
fn shutdown_before_poll_and_cancel_during_get_return_every_token() {
    for cancel in [false,true] {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        let (store, meta) = rt.block_on(store());
        let (send, rx) = mpsc::channel();
        let dev = Remote::new(rt.handle().clone(), store, [(source(1),meta)],
            Instant::now(), move |p: Packet<Flight>| send.send(p).unwrap());
        let mut c = core();
        dev.submit_flights(wave(&mut c));
        if cancel {
            rt.block_on(tokio::task::yield_now());
            drop(dev);
            rt.block_on(tokio::task::yield_now());
        }
        drop(rt);
        let packet = rx.try_recv().unwrap();
        assert_eq!(packet.len(),64);
        for (read,l) in packet {
            assert!(matches!((&l.result,cancel), (Err(Error::Cancelled),true) | (Err(Error::Dropped),false)));
            c.land(read, l.result, l.now_ns);
        }
        assert_eq!(c.ready().count(),64);
        assert!(rx.try_recv().is_err());
    }
}
mod measure;

#[test]
fn bare_seam_accepts_a_turn_without_io_or_a_wake_for_empty() {
    let mut local = Local::new(1, [], Instant::now(), |_: Packet<Read>| panic!()).unwrap();
    Device::submit(&mut local, vec![], &|_| unreachable!());
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let mut remote = Remote::new(rt.handle().clone(), Arc::new(InMemory::new()), [],
        Instant::now(), |_: Packet<Read>| panic!());
    Device::submit(&mut remote, vec![], &|_| unreachable!());
}

#[tokio::test(start_paused = true)]
async fn ready_error_does_not_wait_for_slow_peer() {
    let (store, meta) = store().await;
    let (send, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let dev = Remote::new(Handle::current(),store,[(source(1),meta)],Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap());
    let mut c = core();
    dev.submit_flights(c.issue([1,2].map(|r| (Span::new(source(r),0..1),Test)), |_| false, 0));
    tokio::task::yield_now().await;
    let first = rx.try_recv().unwrap();
    assert_eq!(first.len(),1);
    assert!(matches!(first.results[0].result,Err(Error::Missing)));
    drop(dev);
    let second = rx.recv().await.unwrap();
    assert_eq!(second.len(),1);
    assert!(matches!(second.results[0].result,Err(Error::Cancelled)));
    assert!(rx.recv().await.is_none());
}

#[test]
fn a_decoder_slice_outlives_reuse_and_missing_sources_leave_no_holes() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"abcdefgh").unwrap();
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [(source(1),file.reopen().unwrap())], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    let mut c = core();
    for at in [0,4] {
        dev.submit_flights(c.issue([(Span::new(source(2),at..at+2),Test),
            (Span::new(source(1),at..at+4),Test)], |_| false, 0));
    }
    let first = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let held = first.results[1].result.as_ref().unwrap().slice(1..4).slice(1..2);
    drop(first);
    let second = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(second.results[1].result.as_ref().unwrap().as_ref(), b"efgh");
    assert_eq!(held.as_ref(), b"c");
}

#[test]
fn alternate_buffers_when_consumer_is_one_turn_behind() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"abcdefgh").unwrap();
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [(source(1),file.reopen().unwrap())], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    let get = || {
        dev.submit_flights(core().issue([(Span::new(source(1),0..4),Test)], |_| false, 0));
        rx.recv_timeout(Duration::from_secs(5)).unwrap().results.pop().unwrap().result.unwrap()
    };
    let a = get();
    let b = get();
    let first = a.as_ref().as_ptr();
    drop(a);
    let c = get();
    assert_eq!(first, c.as_ref().as_ptr());
    assert_ne!(first, b.as_ref().as_ptr());
}

#[test]
fn local_returns_the_original_token_allocation() {
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    let reads = wave(&mut core());
    let ptr = reads.as_ptr();
    dev.submit_flights(reads);
    let packet = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(packet.reads.as_ptr(), ptr);
}

#[test]
fn aligned_file_backing_reaches_vortex_even_after_an_unaligned_slice() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(&[7;4096]).unwrap();
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [(source(1),file.reopen().unwrap())], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    dev.submit_flights(core().issue([(Span::new(source(1),0..4096),Test)], |_| false, 0));
    let packet = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let data = packet.results[0].result.as_ref().unwrap();
    let ptr = data.as_ref().as_ptr();
    assert_eq!(ptr.align_offset(256),0);
    let bytes = vortex_buffer::ByteBuffer::from(data.slice(3..4096));
    drop(packet);
    assert_eq!(bytes.as_ptr(), ptr.wrapping_add(3));
    assert_eq!(bytes.as_slice(), &[7;4093]);
}

#[test]
fn large_ranges_reuse_a_backing_without_pinning_it_for_small_reads() {
    let file = tempfile::tempfile().unwrap();
    file.set_len(1<<20).unwrap();
    let (send, rx) = mpsc::channel();
    let dev = Local::new(1, [(source(1),file)], Instant::now(),
        move |p: Packet<Flight>| send.send(p).unwrap()).unwrap();
    let get = |len| {
        dev.submit_flights(core().issue([(Span::new(source(1),0..len),Test)], |_| false, 0));
        rx.recv_timeout(Duration::from_secs(5)).unwrap().results.pop().unwrap().result.unwrap()
    };
    let big = get(1<<20);
    let first = big.as_ref().as_ptr();
    drop(big);
    let small = get(1024);
    assert_ne!(first, small.as_ref().as_ptr());
    assert_eq!(first, get(1<<20).as_ref().as_ptr());
}

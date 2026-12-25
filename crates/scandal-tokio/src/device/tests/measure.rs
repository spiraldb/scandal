//! Run this ignored test once for counts, then with DEVICE_TIME=1 under quiet.sh.
use std::fs::File;
use super::*;
use std::os::unix::fs::FileExt;
use std::thread;
use rustix::time::{ClockId, clock_gettime};

const N: usize = 200_000;
const SIZE: usize = 4096;
const TURN: usize = 64;
const WORKERS: usize = 2;

fn cpu(clock: ClockId) -> u64 {
    let t = clock_gettime(clock);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

fn offset(i: usize) -> u64 { ((i * 7919 % N) * SIZE) as u64 }

fn local(file: &File, askers: usize, bare: bool) -> (u64,u64,u64) {
    let mut lanes = (0..askers).map(|_| vec![]).collect::<Vec<_>>();
    let source = source(1);
    for i in (0..N).step_by(TURN) {
        let reads = core().issue((i..i+TURN).map(|j| {
            let at = offset(j);
            (Span::new(&source,at..at+SIZE as u64),Test)
        }), |_| false, 0);
        assert_eq!(reads.len(), TURN);
        lanes[i/TURN % askers].push(reads);
    }
    let (tx, rx) = mpsc::channel();
    let dev = Local::new(WORKERS, [(source,file.try_clone().unwrap())], Instant::now(),
        move |p: Packet<Flight>| tx.send(p).unwrap()).unwrap();
    let mut returned = Vec::with_capacity(N/TURN);
    let mut submit = 0;
    let mut receive = 0;
    let start = cpu(ClockId::ProcessCPUTime);
    if bare {
        thread::scope(|scope| {
            for w in 0..WORKERS {
                let lanes = &lanes;
                scope.spawn(move || {
                    let mut buf = [0; SIZE];
                    for packet in lanes.iter().flatten().skip(w).step_by(WORKERS) {
                        for read in packet {
                            assert_eq!(file.read_at(&mut buf, read.span.bytes.start).unwrap(), SIZE);
                            std::hint::black_box(&buf);
                        }
                    }
                });
            }
        });
    } else {
        thread::scope(|scope| {
            let mut handles = vec![];
            for lane in lanes {
                let d = &dev;
                handles.push(scope.spawn(move || {
                    let t = cpu(ClockId::ThreadCPUTime);
                    for turn in lane { d.submit_flights(turn); }
                    cpu(ClockId::ThreadCPUTime)-t
                }));
            }
            let t = cpu(ClockId::ThreadCPUTime);
            for _ in 0..N/TURN {
                let packet = rx.recv().unwrap();
                assert_eq!(packet.len(),TURN);
                returned.push(packet.reads);
                for l in packet.results {
                    let data = l.result.unwrap();
                    assert_eq!(data.len(),SIZE);
                    std::hint::black_box(data.as_ref());
                }
            }
            receive = cpu(ClockId::ThreadCPUTime)-t;
            for handle in handles { submit += handle.join().unwrap(); }
        });
        assert_eq!(returned.len(),N/TURN);
    }
    (cpu(ClockId::ProcessCPUTime)-start, submit, receive)
}

#[test]
#[ignore]
fn bars() {
    let timed = std::env::var_os("DEVICE_TIME").is_some();
    let mut file = tempfile::tempfile().unwrap();
    let block = vec![17; SIZE*1000];
    for _ in 0..N/1000 { file.write_all(&block).unwrap(); }
    let mut passed = true;
    for askers in [1,4,32] {
        let mut ratios = vec![];
        for i in 0..if timed { 5 } else { 1 } {
            let a = local(&file,askers,i%2==0);
            let b = local(&file,askers,i%2!=0);
            let ((bare,_,_), (device,submit,receive)) = if i%2==0 { (a,b) } else { (b,a) };
            if timed {
                eprintln!("{askers} bare={bare} device={device} submit={submit} receive={receive}");
                ratios.push(device as f64/bare as f64);
            }
        }
        if timed {
            ratios.sort_by(f64::total_cmp);
            passed &= ratios[2] <= 1.10;
            eprintln!("{askers} median {}",ratios[2]);
        }
        eprintln!("{askers} each side {N} reads {} bytes",N*SIZE);
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    runtime.block_on(async {
        let (store,meta) = store().await;
        let (send,mut rx) = tokio::sync::mpsc::unbounded_channel();
        let dev = Remote::new(Handle::current(),store.clone(),[(source(1),meta)],Instant::now(),
            move |p: Packet<Flight>| send.send(p).unwrap());
        let mut rates = vec![];
        for _ in 0..if timed { 3 } else { 1 } {
            let start = Instant::now();
            let mut packets = 0;
            let before = store.gets.load(std::sync::atomic::Ordering::Relaxed);
            for _ in 0..32 {
                dev.submit_flights(wave(&mut core()));
                let mut count = 0;
                while count < 64 {
                    let p = rx.recv().await.unwrap();
                    packets += 1;
                    for (_,l) in p {
                        assert_eq!(l.result.unwrap().as_ref(), &[42]);
                        count += 1;
                    }
                }
                assert_eq!(count,64);
            }
            assert_eq!(store.gets.load(std::sync::atomic::Ordering::Relaxed) - before,2048);
            if timed { rates.push(0.96/start.elapsed().as_secs_f64()); }
            eprintln!("2048 store reads, 2048 bytes, {packets} packets");
        }
        if timed {
            rates.sort_by(f64::total_cmp);
            eprintln!("store {rates:?}");
            passed &= rates[1] >= 0.95;
        }
    });
    assert!(passed);
}

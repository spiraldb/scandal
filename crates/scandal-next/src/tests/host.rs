//! The contract with hosts: real threads that look again only when they are notified.

use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::pruning::traced;
use super::*;

/// All that wait hear every ring, and rings that nobody has listened for in between are one.
#[derive(Default)]
struct Bell {
    rings: Mutex<u64>,
    heard: Condvar,
}

impl Bell {
    fn ring(&self) {
        *self.rings.lock() += 1;
        self.heard.notify_all();
    }
    fn wait(&self, seen: u64) {
        let mut rings = self.rings.lock();
        while *rings == seen {
            assert!(
                !self
                    .heard
                    .wait_for(&mut rings, Duration::from_secs(20))
                    .timed_out(),
                "nobody notified this thread"
            );
        }
    }
}

/// Every worker holds up to `max` reads before it does them, or hands them to `readers` threads. One
/// more worker is never used.
pub(super) fn threads(
    plan: Plan,
    setup: Setup,
    workers: usize,
    readers: usize,
    max: usize,
) -> Vec<Vec<i64>> {
    let bell = Arc::new(Bell::default());
    let ring = Arc::clone(&bell);
    let rig = open(
        plan,
        Setup {
            workers: workers + 1,
            notify: Arc::new(move || ring.ring()),
            ..setup
        },
    );
    let mut handles = rig.workers.take();
    let unused = handles.pop();
    let (send, receive) = mpsc::channel::<Read>();
    let (receive, out) = (Mutex::new(receive), Mutex::new(BTreeMap::new()));
    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| {
                while let Ok(read) = { receive.lock().recv() } {
                    serve(read, now())
                }
            });
        }
        for mut worker in handles {
            let (send, bell, out) = (send.clone(), &bell, &out);
            scope.spawn(move || {
                let mut held = vec![];
                loop {
                    let seen = *bell.rings.lock();
                    match worker.step(now, max.saturating_sub(held.len())).unwrap() {
                        Progress::Output(batch) => assert!(
                            out.lock()
                                .insert(batch.sequence, (batch.start, values(&batch)))
                                .is_none()
                        ),
                        Progress::Reads(reads) if readers > 0 => {
                            reads.into_iter().for_each(|read| send.send(read).unwrap())
                        }
                        Progress::Reads(reads) => held.extend(reads),
                        Progress::Continue => held.drain(..).for_each(|read| serve(read, now())),
                        Progress::Idle if held.is_empty() => bell.wait(seen),
                        Progress::Idle => held.drain(..).for_each(|read| serve(read, now())),
                        Progress::Done => return,
                    }
                }
            });
        }
        drop(send);
    });
    drop(unused);
    let out = out.into_inner();
    assert!(
        out.keys().copied().eq(0..out.len() as u64),
        "gaps in {:?}",
        out.keys()
    );
    assert_eq!(rig.stats().leaves_reopened, 0);
    out.into_values().flat_map(|(_, rows)| rows).collect()
}

#[test]
fn threads_agree_whoever_reads() {
    for round in 0..40 {
        let (ordered, small, readers) = (round % 2 == 0, round % 4 > 1, [0, 1, 0, 3, 1][round % 5]);
        let memory = if small { 20_000 } else { 1 << 30 };
        let filter = Some(and(lt(col("b"), 5), gte(col("a"), 777)));
        let plan = concat(
            (0..40)
                .map(|i| flat(i * 2000, 2000, [1000, 300, 70], round % 3 == 0))
                .collect(),
        );
        let mut rows = threads(
            plan,
            Setup {
                filter,
                ordered,
                memory,
                ..Default::default()
            },
            4,
            readers,
            1 + round % 3,
        );
        if !ordered {
            rows.sort_unstable();
        }
        same(
            rows,
            expect(80_000, &[0, 1, 2], |row| row % 10 < 5 && row >= 777),
        );
    }
}

/// Workers join while the scan runs, and leave when they like.
#[test]
fn workers_come_and_go() {
    let rig = open(flat(0, 100_000, [1000, 300, 70], false), Setup::default());
    let mut rows = vec![];
    loop {
        let mut worker = rig.worker();
        match worker.step(now, 1).unwrap() {
            Progress::Output(batch) => rows.extend(values(&batch)),
            Progress::Reads(reads) => {
                drop(worker);
                reads.into_iter().for_each(|read| serve(read, now()))
            }
            Progress::Idle => panic!("all reads are done"),
            Progress::Continue => {}
            Progress::Done => break,
        }
    }
    same(rows, expect(100_000, &[0, 1, 2], |_| true));
}

/// A host that has no room sees none, and may come back for them whenever it likes.
#[test]
fn reads_go_to_whoever_can_issue_them() {
    let scan = open(
        flat(0, 1000, [100; 3], false),
        Setup {
            workers: 2,
            ..Default::default()
        },
    );
    scan.until_idle();
    let mut workers = scan.workers.borrow_mut();
    assert!(matches!(workers[0].step(now, 0), Ok(Progress::Idle)));
    // Neighbours are read together, so there is one for each column.
    let mut take = |max| match workers[1].step(now, max) {
        Ok(Progress::Reads(reads)) => reads,
        _ => panic!("three are queued"),
    };
    let (two, one) = (take(2), take(8));
    assert_eq!((two.len(), one.len()), (2, 1));
    assert!(matches!(workers[1].step(now, 8), Ok(Progress::Idle)));
    drop(workers);
    two.into_iter().chain(one).for_each(|read| scan.serve(read));
    same(run(&scan), expect(1000, &[0, 1, 2], |_| true));
}

/// What has just arrived may make a read unnecessary that is not needed for sure.
#[test]
fn evidence_is_applied_before_optional_reads_are_issued() {
    for lends in [false, true] {
        let group = |g: u64| {
            let table = Cell::new(
                vec![Need::Bytes(Span {
                    object: METADATA,
                    offset: g << 30,
                    len: 8,
                })],
                move |_| Ok(Step::Ready(zones(0, g * 100, 100, 100), 8)),
            );
            let mut plan = structure(vec![leaf(&plain(), 0, g * 100, 100)]);
            plan = plan.with_evidence(evidence(vec![(0, table)]));
            plan
        };
        let resident: Lend = Arc::new(|_| None);
        let setup = Setup {
            link: MEMORY_LINK,
            filter: Some(lt(col("a"), 0)),
            projection: vec![0],
            ordered: false,
            workers: 2,
            resident: lends.then_some(resident),
            ..Default::default()
        };
        let scan = open(concat(vec![group(0), group(1)]), setup);
        scan.until_idle();
        let mut worker = scan.workers.borrow_mut().pop().unwrap();
        let mut take = || match worker.step(now, 1).unwrap() {
            Progress::Reads(mut reads) => reads.pop(),
            _ => None,
        };
        scan.serve(take().expect("two tables are queued"));
        assert!(take().is_none(), "the first has not been applied");
        assert!(take().is_some());
    }
}

/// Batches of one group share the leaf of `a`, so workers wait for each other to open it.
#[test]
fn workers_wait_for_a_leaf_that_another_opens() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain {
        spin: 200,
        ..Default::default()
    });
    let group = |g: u64| {
        structure(vec![
            leaf(&codec, 0, g * 64, 64),
            pages(&codec, 1, g * 64, 64, 8, false),
        ])
    };
    for _ in 0..30 {
        let setup = Setup {
            filter: Some(gte(col("a"), 0)),
            projection: vec![0, 1],
            lookahead: Lookahead::Fixed(1 << 20),
            ..Default::default()
        };
        same(
            threads(concat((0..200).map(group).collect()), setup, 16, 0, 8),
            expect(200 * 64, &[0, 1], |_| true),
        );
    }
}

/// Outcomes are published without the registry lock, between the two looks that a worker takes at
/// its leaves. One leaf is slow and many are open already.
#[test]
fn a_leaf_may_open_while_a_worker_looks() {
    let (rows, wide) = (64 * 100, 100);
    for round in 0..30 {
        let slow: Arc<dyn ErasedCodec> = Arc::new(Plain {
            spin: 5 + round % 40,
            ..Default::default()
        });
        let codec = plain();
        let mut fields = vec![pages(&slow, 0, 0, rows, 64, false)];
        fields.extend((1..wide).map(|field| leaf(&codec, field, 0, rows)));
        let setup = Setup {
            projection: (0..wide).collect(),
            lookahead: Lookahead::Fixed(1 << 20),
            ..Default::default()
        };
        assert_eq!(
            threads(structure(fields), setup, 8, 0, 8).len() as u64,
            rows
        );
    }
}

/// It may be called while another call has not returned, and the scan can be used meanwhile.
#[test]
fn notifications_hold_no_lock() {
    let slot: Arc<Mutex<Option<mpsc::Sender<mpsc::Sender<()>>>>> = Arc::default();
    let (ask, answered) = (Arc::clone(&slot), Arc::new(AtomicUsize::new(0)));
    let count = Arc::clone(&answered);
    let notify = Arc::new(move || {
        if let Some(ask) = ask.lock().take() {
            let (send, heard) = mpsc::channel();
            ask.send(send).unwrap();
            count.fetch_add(
                usize::from(heard.recv_timeout(Duration::from_secs(5)).is_ok()),
                SeqCst,
            );
        }
    });
    let scan = open(
        flat(0, 1000, [1000; 3], false),
        Setup {
            workers: 2,
            notify,
            ..Default::default()
        },
    );
    let mut other = scan.workers.borrow_mut().pop().unwrap();
    let (send, asked) = mpsc::channel::<mpsc::Sender<()>>();
    *slot.lock() = Some(send);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let reply = asked.recv().unwrap();
            other.step(now, 0).unwrap();
            reply.send(()).unwrap()
        });
        scan.until_idle();
    });
    assert_eq!(answered.load(SeqCst), 1);
}

fn fails(scan: &Rig, text: &str) {
    for worker in [0, 1, 0, 1] {
        let error = scan
            .step_as(worker)
            .err()
            .unwrap_or_else(|| panic!("worker {worker} was not told of {text}"));
        assert!(error.to_string().contains(text), "{error}");
    }
}

/// Nobody can take a scan that failed for one that is complete.
#[test]
fn every_worker_gets_the_first_failure_for_ever() {
    let heard = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&heard);
    let scan = open(
        flat(0, 1000, [100; 3], false),
        Setup {
            workers: 2,
            notify: Arc::new(move || {
                count.fetch_add(1, SeqCst);
            }),
            ..Default::default()
        },
    );
    scan.until_idle();
    let mut reads = scan.reads(8);
    heard.store(0, SeqCst);
    reads
        .pop()
        .unwrap()
        .complete(scan.now(), Err(vortex_err!("bad disk")));
    reads.into_iter().for_each(|read| scan.serve(read));
    assert!(heard.load(SeqCst) > 0);
    while scan.step().is_ok() {}
    scan.cancel(vortex_err!("too late"));
    fails(&scan, "bad disk");
    assert!(scan.reads(8).is_empty());

    let scan = open(
        flat(0, 1000, [100; 3], false),
        Setup {
            workers: 2,
            ..Default::default()
        },
    );
    scan.until_idle();
    // Whatever the host lets go of can be read again.
    let spans = |reads: &[Read]| reads.iter().map(Read::span).collect::<Vec<_>>();
    let first = spans(&scan.reads(8));
    let again = scan.reads(8);
    assert_eq!(spans(&again), first);
    again.into_iter().for_each(|read| scan.serve(read));
    same(run(&scan), expect(1000, &[0, 1, 2], |_| true));
}

/// It may fail to convert the last batch when the scan is done with it.
#[test]
fn a_failure_of_the_host_ends_the_scan_for_all() {
    for finished in [false, true] {
        let scan = open(
            flat(0, 1000, [100; 3], false),
            Setup {
                workers: 2,
                ..Default::default()
            },
        );
        if finished {
            run(&scan);
        }
        scan.cancel(vortex_err!("cannot export"));
        fails(&scan, "cannot export");
    }
    let Rig { scan, workers, .. } = open(flat(0, 1000, [100; 3], false), Setup::default());
    drop(scan);
    assert!(workers.borrow_mut()[0].step(now, 1).is_err());
}

/// A footer that says where the rest of it is.
#[test]
fn a_cell_keeps_its_inputs_through_more() {
    let head = Span {
        object: METADATA,
        offset: 0,
        len: 8,
    };
    let footer = |last: bool| {
        Cell::read((head, None::<Span>), move |(first, rest)| match rest {
            None => Ok(Step::More(Span {
                object: METADATA,
                offset: 8,
                len: 100,
            })),
            Some(rest) if last => Ok(Step::Ready(first.len() + rest.len(), 8)),
            Some(_) => Err(vortex_err!("no magic")),
        })
    };
    for good in [true, false] {
        let whole = Cell::read(footer(good), |part| Ok(Step::Ready(*part + 1, 8)));
        let mut reads = 0;
        let result = crate::seam::load(&whole, &session(), |span| {
            reads += 1;
            Ok(answer(span))
        });
        assert_eq!(reads, 2);
        if good {
            assert_eq!(*result.unwrap(), 109);
        } else {
            assert!(result.unwrap_err().to_string().contains("no magic"));
        }
    }
}

/// The footer of a table is read and parsed once, however many scans follow, whether they start from the
/// plan itself or from a table that names it.
#[test]
fn a_loaded_footer_serves_the_scans_that_follow() {
    let parsed = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&parsed);
    let footer = Cell::read(
        Span {
            object: METADATA,
            offset: 0,
            len: 8,
        },
        move |_| {
            count.fetch_add(1, SeqCst);
            Ok(Step::Ready(Arc::new(flat(0, 1000, [100; 3], true)), 8))
        },
    );
    let plan =
        Arc::clone(&*crate::seam::load(&footer, &session(), |span| Ok(answer(span))).unwrap());
    let table = || {
        Plan::unopened(
            plan.rows(),
            plan.dtype().clone(),
            Cell::ready(Arc::clone(&plan)),
        )
    };
    for plan in [
        concat(vec![table()]),
        table(),
        Plan::concat(plan.dtype().clone(), vec![Arc::clone(&plan)]).unwrap(),
    ] {
        let (rows, reads) = traced(&open(
            plan,
            Setup {
                filter: Some(lt(col("a"), 500)),
                ..Default::default()
            },
        ));
        same(rows, expect(1000, &[0, 1, 2], |row| row < 500));
        assert!(
            !reads.is_empty() && reads.iter().all(|span| span.object != METADATA),
            "{reads:?}"
        );
    }
    assert_eq!(parsed.load(SeqCst), 1);
}

//! Exercise the same production workers on a migrating Tokio pool and fixed OS threads.

#![allow(clippy::expect_used, clippy::panic, clippy::tests_outside_test_module)]

use std::future::{Future, poll_fn};
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use scandal::compile::Blueprint;
use scandal::format::ScanRequest;
use scandal::plan::{Plan, PlanSequence, RowIdLeaf, ScanQuery};
use scandal::scan::{OrderMode, Scan, Step, Worker};
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

const CHILD_ROWS: u64 = 1024;
const LIMIT: u64 = 2 * CHILD_ROWS + 7;

#[derive(Debug, Default)]
struct MillionChildren {
    opened: AtomicUsize,
    prune_first: bool,
}

impl PlanSequence for MillionChildren {
    fn len(&self) -> usize {
        1_000_000
    }

    fn row_count(&self) -> u64 {
        self.len() as u64 * CHILD_ROWS
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);
        &DTYPE
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * CHILD_ROWS;
        start..start + CHILD_ROWS
    }

    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let base = self.child_row_range(idx).start;
        assert!(base < LIMIT, "materialized poisoned tail child {idx}");
        self.opened.fetch_add(1, Ordering::Relaxed);
        if self.prune_first && idx == 0 {
            return Ok(Arc::new(Plan::Concat {
                row_count: 0,
                dtype: self.dtype().clone(),
                children: vec![Arc::new(Plan::Empty {
                    dtype: self.dtype().clone(),
                })],
            }));
        }
        Ok(RowIdLeaf::new(base, CHILD_ROWS).into_plan())
    }
}

struct ThreadWake {
    thread: Thread,
    signalled: AtomicBool,
}

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.signalled.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

// One worker future per thread. A wake between poll and park leaves a token.
fn run_fixed<T>(task: impl Future<Output = T>) -> T {
    let signal = Arc::new(ThreadWake {
        thread: thread::current(),
        signalled: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut task = pin!(task);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Poll::Ready(result) = task.as_mut().poll(&mut cx) {
            return result;
        }
        // Spurious unparks must not hide a missing wakeup.
        while !signal.signalled.swap(false, Ordering::Acquire) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "worker stalled");
            thread::park_timeout(remaining);
        }
    }
}

enum Rendezvous {
    Producer(oneshot::Sender<()>, oneshot::Receiver<()>),
    Peer(oneshot::Receiver<()>, oneshot::Sender<()>),
    Solo,
}

async fn collect(mut worker: Worker, role: Rendezvous) -> Vec<ArrayRef> {
    let mut batches = Vec::new();
    // Hold the sole flat lease until the other worker has actually registered a
    // waker on the order buffer. No sleep or scheduler timing decides this race.
    match role {
        Rendezvous::Producer(claimed, registered) => {
            let Step::Compute(work) = worker.poll().expect("claim flat lease") else {
                panic!("expected flat decode");
            };
            claimed.send(()).expect("peer alive");
            registered.await.expect("peer installed waiter");
            let result = work.execute().expect("decode");
            batches.extend(worker.complete(result).expect("publish"));
        }
        Rendezvous::Peer(claimed, registered) => {
            claimed.await.expect("producer claimed lease");
            let Step::Blocked(waiter) = worker.poll().expect("poll peer") else {
                panic!("expected peer to block behind the held lease");
            };
            let mut wait = pin!(waiter.wait());
            let mut signal = Some(registered);
            poll_fn(|cx| {
                let state = wait.as_mut().poll(cx);
                if let Some(tx) = signal.take() {
                    assert!(state.is_pending());
                    tx.send(()).expect("producer alive");
                }
                state
            })
            .await;
        }
        Rendezvous::Solo => {}
    }
    loop {
        match worker.poll().expect("poll worker") {
            Step::Batch(batch) => batches.push(batch),
            Step::Compute(work) => {
                let result = work.execute().expect("execute");
                batches.extend(worker.complete(result).expect("complete"));
            }
            Step::Blocked(waiter) => waiter.wait().await,
            Step::Done => return batches,
        }
    }
}

#[derive(Clone, Copy)]
enum Host {
    Tokio,
    Fixed,
}

impl Host {
    fn run(self, scan: &Scan, roles: Vec<Rendezvous>) -> Vec<ArrayRef> {
        let tasks = roles.into_iter().map(|role| collect(scan.worker(), role));
        match self {
            Self::Tokio => {
                let runtime = Builder::new_multi_thread()
                    .enable_time()
                    .worker_threads(2)
                    .build()
                    .expect("Tokio runtime");
                let handles: Vec<_> = tasks.map(|task| runtime.spawn(task)).collect();
                let mut batches = Vec::new();
                for handle in handles {
                    batches.extend(
                        runtime
                            .block_on(async {
                                tokio::time::timeout(Duration::from_secs(10), handle).await
                            })
                            .expect("Tokio worker stalled")
                            .expect("Tokio worker"),
                    );
                }
                batches
            }
            Self::Fixed => {
                let handles: Vec<_> = tasks
                    .map(|task| thread::spawn(move || run_fixed(task)))
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().expect("fixed worker"))
                    .collect()
            }
        }
    }

    fn check(self, plan: Arc<Plan>, limit: Option<u64>) {
        let expected = limit.unwrap_or_else(|| plan.row_count());
        let blueprint = Arc::new(Blueprint::project_all(plan.dtype(), None));
        let scan = Scan::open(plan, ScanRequest::new(blueprint), OrderMode::RowOrdered);
        let (scan, roles) = if let Some(limit) = limit {
            (
                scan.with_row_limit(limit).with_expected_workers(4),
                (0..4).map(|_| Rendezvous::Solo).collect(),
            )
        } else {
            let (claimed_tx, claimed_rx) = oneshot::channel();
            let (registered_tx, registered_rx) = oneshot::channel();
            (
                scan.with_expected_workers(2),
                vec![
                    Rendezvous::Producer(claimed_tx, registered_rx),
                    Rendezvous::Peer(claimed_rx, registered_tx),
                ],
            )
        };
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut ids = Vec::new();
        for batch in self.run(&scan, roles) {
            let array = batch.execute::<PrimitiveArray>(&mut ctx).expect("row IDs");
            ids.extend_from_slice(array.as_slice::<u64>());
        }
        // Worker join order is independent of the order buffer's publication order.
        if limit.is_some() {
            ids.sort_unstable();
        }
        assert!(ids.into_iter().eq(0..expected), "wrong row ID sequence");
    }
}

#[test]
fn flat_decode_wakes_blocked_peer_on_both_hosts() {
    for host in [Host::Fixed, Host::Tokio] {
        host.check(RowIdLeaf::new(0, 4096).into_plan(), None);
    }
}

#[test]
fn million_child_limit_stops_mid_child_on_both_hosts() {
    for host in [Host::Fixed, Host::Tokio] {
        let children = Arc::new(MillionChildren::default());
        let sequence: Arc<dyn PlanSequence> = Arc::<MillionChildren>::clone(&children);
        host.check(Arc::new(Plan::Sequence(sequence)), Some(LIMIT));
        assert_eq!(children.opened.load(Ordering::Relaxed), 3);
    }
}

#[test]
fn ordered_limit_skips_deleted_children_without_opening_the_tail() {
    let children = Arc::new(MillionChildren::default());
    let plan = Arc::new(Plan::Deleted {
        data: Arc::new(Plan::Sequence(Arc::<MillionChildren>::clone(&children))),
        deletes: Arc::new(scandal::split::ResolvedDeleteSource::new(
            scandal::plan::RowSet::from_range(0..CHILD_ROWS + 5),
        )),
    });
    let blueprint = Arc::new(Blueprint::project_all(plan.dtype(), None));
    let scan = Scan::open(plan, ScanRequest::new(blueprint), OrderMode::RowOrdered)
        .with_row_limit(CHILD_ROWS);
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut ids = Vec::new();
    for batch in Host::Fixed.run(&scan, vec![Rendezvous::Solo]) {
        let array = batch.execute::<PrimitiveArray>(&mut ctx).expect("row IDs");
        ids.extend_from_slice(array.as_slice::<u64>());
    }
    assert!(ids.into_iter().eq(CHILD_ROWS + 5..2 * CHILD_ROWS + 5));
    assert_eq!(children.opened.load(Ordering::Relaxed), 2);
}

#[test]
fn empty_concat_retires_its_declared_span_and_reopens_the_limit_window() {
    for host in [Host::Tokio, Host::Fixed] {
        let children = Arc::new(MillionChildren {
            prune_first: true,
            ..Default::default()
        });
        let sequence: Arc<dyn PlanSequence> = Arc::<MillionChildren>::clone(&children);
        let plan = Arc::new(Plan::Sequence(sequence));
        let blueprint = Arc::new(Blueprint::project_all(plan.dtype(), None));
        let scan = Scan::open(plan, ScanRequest::new(blueprint), OrderMode::RowOrdered)
            .with_expected_workers(2)
            .with_row_limit(1);
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let batches = host.run(&scan, vec![Rendezvous::Solo, Rendezvous::Solo]);
        assert_eq!(batches.len(), 1);
        let ids = batches
            .into_iter()
            .next()
            .expect("one batch")
            .execute::<PrimitiveArray>(&mut ctx)
            .expect("row IDs");
        assert_eq!(ids.as_slice::<u64>(), &[CHILD_ROWS]);
        assert_eq!(children.opened.load(Ordering::Relaxed), 2);
    }
}

use std::cell::Cell;
use std::future;

use futures::FutureExt;
use futures::channel::oneshot;
use vortex_array::dtype::{Nullability, PType};

use super::*;
use crate::budget::SegmentBudget;
use crate::io::IoLimits;

#[test]
fn ordered_tasks_recover_parallelism_and_keep_completed_results_bounded() {
    let budget = SegmentBudget::new(4096);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = scheduler.scope().with_decode_limits(6, Some(2048)).child();
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let plan = io.plan_decodes(512, &dtype, NonZeroU32::new(64).unwrap());
    let pressure = budget.try_force_acquire(4096).unwrap();
    let (release, gate) = oneshot::channel();
    let mut first = Some(gate);
    let admitted = Cell::new(0);
    let tasks = stream::iter(0..8).map(|index| {
        admitted.set(admitted.get() + 1);
        let gate = first.take();
        async move {
            if let Some(gate) = gate {
                gate.await.unwrap();
            }
            index
        }
    });
    let mut results = plan.ordered(tasks);
    assert!(results.next().now_or_never().is_none());
    assert_eq!(admitted.get(), 1);
    drop(pressure);
    assert!(results.next().now_or_never().is_none());
    assert!(results.next().now_or_never().is_none());
    // Six consumers share a target of sixteen tasks, rounded up per stream.
    assert_eq!(admitted.get(), 3);
    release.send(()).unwrap();
    assert_eq!(
        results.collect::<Vec<_>>().now_or_never().unwrap(),
        (0..8).collect::<Vec<_>>()
    );
}

#[cfg(all(loom, feature = "loom"))]
#[test]
fn loom_sibling_admission_races_decoder_cancellation() {
    loom::model(|| {
        let remaining = Arc::new(DecodeCredit::new(512));
        let account = || Lookahead {
            remaining: Some(Arc::clone(&remaining)),
            held: 0,
        };
        let mut first = account();
        let mut sibling = account();
        let peer = loom::thread::spawn(move || {
            first.take(512);
            first
        });
        sibling.take(512);
        let first = peer.join().unwrap();
        assert_eq!(first.held + sibling.held, 512);
        let cancel = loom::thread::spawn(move || drop(first));
        sibling.take(512);
        cancel.join().unwrap();
        drop(sibling);
        assert_eq!(remaining.load(Ordering::Relaxed), 512);
    });
}

#[test]
fn siblings_share_optional_credit_and_reclaim_it_on_cancellation() {
    for extra in [0, 2] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let root = scheduler.scope().with_decode_limits(4, Some(extra * 512));
        let admitted = Cell::new(0);
        let decoder = || {
            let child = root.child();
            let mut session = child.session();
            let io = IoContext::new(&child, &mut session);
            let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
            let plan = io.plan_decodes(512, &dtype, NonZeroU32::new(64).unwrap());
            plan.ordered(stream::repeat_with(|| {
                admitted.set(admitted.get() + 1);
                future::pending::<()>()
            }))
        };
        let mut first = decoder();
        let mut sibling = decoder();
        assert!(first.next().now_or_never().is_none());
        assert!(sibling.next().now_or_never().is_none());
        assert_eq!(admitted.get(), 2 + extra);
        drop(first);
        assert!(sibling.next().now_or_never().is_none());
        assert_eq!(admitted.get(), 2 + 2 * extra);
    }
}

#[test]
fn pending_source_refunds_unused_credit_and_promotes_the_next_task() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope().with_decode_limits(4, Some(512));
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let decoder = || io.plan_decodes(512, &dtype, NonZeroU32::new(64).unwrap());
    let mut stalled =
        decoder().ordered(stream::iter([future::pending::<()>()]).chain(stream::pending()));
    assert!(stalled.next().now_or_never().is_none());

    let admitted = Cell::new(0);
    let mut sibling = decoder().ordered(stream::repeat_with(|| {
        admitted.set(admitted.get() + 1);
        future::ready(())
    }));
    for index in 0..4 {
        assert_eq!(sibling.next().now_or_never(), Some(Some(())));
        // The stalled source holds no optional credit. Each delivery
        // promotes its successor, making room for one more task.
        assert_eq!(admitted.get(), index + 2);
    }
}

#[test]
fn dropping_a_stalled_decoder_releases_all_admitted_inputs() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(1024, 2), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    let input = Arc::new(());
    let tasks = stream::repeat_with(|| {
        let retained = Arc::clone(&input);
        async move {
            future::pending::<()>().await;
            retained
        }
    });
    let mut results = io
        .plan_decodes(
            512,
            &DType::Binary(Nullability::Nullable),
            NonZeroU32::new(16).unwrap(),
        )
        .ordered(tasks);
    assert!(results.next().now_or_never().is_none());
    assert_eq!(Arc::strong_count(&input), 3);
    drop(results);
    assert_eq!(Arc::strong_count(&input), 1);
}

#[test]
fn decoder_respects_the_tighter_byte_limit_and_progresses_below_one_row() {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    for (bytes, memory, expected) in [(256, 1024, 32), (0, 512, 64), (1, 1, 16)] {
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::new(bytes, 8),
            Some(SegmentBudget::new(memory)),
        ));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let io = IoContext::new(&scope, &mut session);
        let plan = io.plan_decodes(256, &dtype, NonZeroU32::MAX);
        assert_eq!(plan.batch_rows(), expected);
        let tasks = stream::iter((0..256).step_by(expected as usize).map(future::ready));
        let rows = plan
            .ordered(tasks)
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap();
        assert_eq!(rows.len(), 256 / expected as usize);
    }
}

#[test]
fn windows_follow_live_pressure_and_only_charge_admitted_tasks() {
    let budget = SegmentBudget::new(4096);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = scheduler.scope().with_decode_limits(4, Some(1024));
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    let rows = RowSet::from_range(10..585);
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let plan = io.plan_decodes(rows.len(), &dtype, NonZeroU32::new(64).unwrap());
    let mut windows = plan.windows(&rows);
    let (_, first, child) = windows.next().unwrap();
    assert_eq!(first, 192);
    // A second consumer can still use the full allowance before the child polls.
    assert_eq!(plan.windows(&rows).next().unwrap().1, 192);
    let mut active = child.ordered(stream::repeat_with(future::pending::<()>));
    assert!(active.next().now_or_never().is_none());
    assert_eq!(windows.next().unwrap().1, 64);
    drop(active);
    assert_eq!(windows.next().unwrap().1, 192);
    let pressure = budget.try_force_acquire(4096).unwrap();
    assert_eq!(windows.next().unwrap().1, 64);
    drop(pressure);
    let (tail, count, _) = windows.next().unwrap();
    assert_eq!(tail.as_slice(), std::slice::from_ref(&(522..585)));
    assert_eq!(count, 63);
    assert!(windows.next().is_none());
}

#[test]
fn window_width_respects_read_slots_workers_and_saturating_credit() {
    let rows = RowSet::from_range(0..u64::MAX);
    for (slots, workers, expected) in [(2, 1, 2), (16, 6, 3), (16, 32, 1)] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(0, slots), None));
        let scope = scheduler
            .scope()
            .with_decode_limits(workers, Some(usize::MAX));
        let mut session = scope.session();
        let io = IoContext::new(&scope, &mut session);
        let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
        let plan = io.plan_decodes(rows.len(), &dtype, NonZeroU32::MIN);
        assert_eq!(plan.windows(&rows).next().unwrap().1, expected);
    }
}

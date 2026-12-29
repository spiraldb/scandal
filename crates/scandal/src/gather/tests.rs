use super::*;
use crate::fields::Path;
use crate::plan::FieldOrdinal;
use crate::plan::{
    Bound, Cell, Children, Codec, ColumnPlan, Directory, Object, Opening, Run, Step,
};
use crate::scan::{Progress, Query, Scan, Wanted};
use crate::seam::Load;
use crate::values::Store;
use scandal_core::Estimate;
use std::sync::atomic::AtomicUsize;
use vortex_array::IntoArray;
use vortex_array::arrays::{FixedSizeListArray, fixed_size_list::FixedSizeListArraySlotsExt};
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray, struct_::StructArrayExt};
use vortex_array::dtype::{Nullability::NonNullable, PType, StructFields};
use vortex_session::VortexSession;

fn fixture(limit: usize) -> (Arc<Gather>, Arc<AtomicUsize>) {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let schema = DType::Struct(
        StructFields::new(["n"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let pages = (0..4)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                3,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: i * 1_000_000,
                    len: 3,
                },
                |bytes| {
                    Ok(
                        PrimitiveArray::from_iter(bytes.iter().copied().map(i64::from))
                            .into_array(),
                    )
                },
            ))
        })
        .collect();
    let col = ColumnPlan::concat(dtype, pages).unwrap();
    let plan = Plan::group(12, schema, Children::resident(vec![Arc::new(col)])).unwrap();
    let calls = Arc::new(AtomicUsize::default());
    static SESSION: std::sync::LazyLock<VortexSession> =
        std::sync::LazyLock::new(crate::session::new_scan_session);
    let mut config = Config::new(SESSION.clone());
    config.reads = 8;
    config.memory = limit;
    let bell = calls.clone();
    config.notify = Arc::new(move || {
        bell.fetch_add(1, Relaxed);
    });
    config.reader = config.notify.clone();
    (
        Gather::open(Arc::new(plan), vec![0], config).unwrap(),
        calls,
    )
}

fn land(read: Read) {
    let r = read.span().offset / 1_000_000 * 3;
    read.complete(1, Ok(vec![r as u8, r as u8 + 1, r as u8 + 2].into()))
}

fn values(batch: &Delivery, g: &Gather) -> Vec<i64> {
    let ctx = &mut g.ctx.clone();
    batch
        .array
        .clone()
        .execute::<StructArray>(ctx)
        .unwrap()
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(ctx)
        .unwrap()
        .as_slice::<i64>()
        .to_vec()
}

#[test]
fn overlapping_batches_reverse_landings_and_cancel() {
    let (g, bell) = fixture(1 << 20);
    g.announce(7, Arc::from([2, 8])).unwrap();
    g.announce(3, Arc::from([5, 1, 5, 6, 0])).unwrap();
    g.announce(2, Arc::from([0, 8, 1])).unwrap();
    g.announce(1, Arc::from([10])).unwrap();
    while g.turn().unwrap() {}
    g.cancel(1);
    let mut reads = Vec::from_iter(std::iter::from_fn(|| g.next_read(0)));
    assert_eq!(reads.len(), 3);
    g.cancel(7);
    g.end();
    let previous = bell.load(Relaxed);
    land(reads.pop().unwrap());
    assert!(previous < bell.load(Relaxed));
    while g.turn().unwrap() {}
    assert!(g.pop().unwrap().is_pending());
    while let Some(read) = reads.pop() {
        land(read)
    }
    while g.turn().unwrap() {}
    for (id, want) in [(3, vec![5, 1, 5, 6, 0]), (2, vec![0, 8, 1])] {
        let Poll::Ready(Some(got)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(got.id, id);
        assert_eq!(values(&got, &g), want);
    }
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
    // Duplicate lanes and subscribers share the three decoded pages.
    assert_eq!(g.stats().pages_decoded, 3);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn borrowed_head_returns_a_read_and_accepts_late_work() {
    let (g, _) = fixture(1);
    g.announce(9, Arc::from([11, 0, 11])).unwrap();
    let mut returned = false;
    let mut ids = vec![];
    for _ in 0..100 {
        if let Poll::Ready(batch) = g.pop().unwrap() {
            let Some(batch) = batch else { break };
            ids.push(batch.id);
            assert_eq!(values(&batch, &g), [11, 0, 11]);
            assert!(g.io.memory.drawn() > 0);
            if ids.len() == 1 {
                g.announce(10, Arc::from([11, 0, 11])).unwrap();
                g.end()
            }
        }
        g.turn().unwrap();
        if let Some(read) = g.next_read(0) {
            if !std::mem::replace(&mut returned, true) {
                drop(read)
            } else {
                land(read)
            }
        }
    }
    assert_eq!(ids, [9, 10]);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn cancelled_flight_does_not_feed_a_later_batch() {
    let (g, _) = fixture(4096);
    g.announce(1, Arc::from([0])).unwrap();
    while g.turn().unwrap() {}
    let before = g.io.memory.drawn();
    let old = g.next_read(0).unwrap();
    assert_eq!(g.open_blocks(), 1);
    assert_eq!(g.io.memory.drawn() - before, old.span().len as usize);
    g.cancel(1);
    assert_eq!(g.open_blocks(), 0);
    g.announce(2, Arc::from([0])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    old.complete(1, Err(VortexError::external("obsolete read")));
    assert_eq!(g.open_blocks(), 1);
    land(g.next_read(1).unwrap());
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&batch, &g), [0]);
}

/// Source row r holds r. Vary when a batch enters, which user departs
/// and the order of host actions independently of the block layout.
#[test]
fn generated_cases() {
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |v| v.parse().unwrap());
    let first = std::env::var("SCANDAL_SEED").map_or(0usize, |s| s.parse().unwrap());
    for seed in first..first + count {
        for with_deletes in [false, true] {
            exercise(seed, with_deletes);
        }
    }
}

fn exercise(seed: usize, with_deletes: bool) {
    let mut state = seed as u64 + 1;
    let mut pick = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    let limit = [1, 128, 4096][pick(3) as usize];
    let (g, _) = fixture(limit);
    let deleted = |row: u64| with_deletes && seed as u64 & (1 << row) != 0;
    let g = if with_deletes {
        let rows = (0..12).filter(|&r| deleted(r)).collect();
        let flags = Cell::ready(crate::kernel::RowSet::from_indices(rows).unwrap());
        let file = Plan::deleting(g.plan.clone(), flags).unwrap();
        let mut config = Config::new(g.ctx.session().clone());
        config.memory = limit;
        let file = Arc::new(file);
        let footer = if seed.is_multiple_of(3) {
            Cell::ready(file.clone())
        } else {
            struct Trailer;
            let plan = file.clone();
            let footer = Cell::read(
                Span {
                    object: 0,
                    offset: 4_000_000,
                    len: 3,
                },
                move |_| Ok(Step::Ready(plan.clone(), 3)),
            )
            .keyed::<Trailer>(0, 4_000_003, 0);
            config.store = Some(Store::new(usize::MAX));
            let objects = vec![crate::plan::Object {
                name: vec![0],
                revision: vec![1],
            }];
            config.objects = objects.clone().into();
            if seed % 3 == 1 {
                let bound = Load::new(&footer, g.ctx.session(), &objects)
                    .with_store(
                        config.store.clone(),
                        Estimate::LOCAL_DISK,
                        || 0,
                        Default::default(),
                    )
                    .run(|_| Ok(vec![12, 13, 14].into()), || unreachable!())
                    .unwrap();
                assert!(Arc::ptr_eq(&file, &bound));
            }
            footer
        };
        let dir = Directory::plan(file.dtype().clone(), vec![footer]);
        Gather::open(Arc::new(dir), vec![0], config).unwrap()
    } else {
        g
    };
    let mut reads = vec![];
    let mut expected = VecDeque::new();
    let mut left = 1 + pick(8);
    let mut ended = false;
    for _ in 0..1000 {
        if left != 0 && pick(3) == 0 {
            left -= 1;
            let rows: Vec<u64> = (0..pick(12)).map(|_| pick(12)).collect();
            g.announce(left, rows.clone().into()).unwrap();
            expected.push_back((left, rows));
        }
        if left == 0 && !ended {
            g.end();
            ended = true;
        }
        if !expected.is_empty() && pick(23) == 0 {
            let i = pick(expected.len() as u64) as usize;
            g.cancel(expected.remove(i).unwrap().0);
        }
        g.turn().unwrap();
        if let Some(read) = g.next_read(0) {
            reads.push(read)
        }
        if !reads.is_empty() && pick(3) != 0 {
            let read = reads.swap_remove(pick(reads.len() as u64) as usize);
            if pick(7) != 0 {
                land(read)
            }
        }
        if pick(2) == 0
            && let Poll::Ready(batch) = g.pop().unwrap()
        {
            let Some(batch) = batch else {
                assert!(expected.is_empty() && ended, "seed {seed}");
                break;
            };
            let (id, rows) = expected.pop_front().unwrap();
            assert_eq!(batch.id, id, "seed {seed}");
            let gone = rows
                .iter()
                .enumerate()
                .filter_map(|(i, &r)| deleted(r).then_some(i as u32));
            assert_eq!(batch.missing(), gone.collect::<Vec<_>>(), "seed {seed}");
            let kept = rows.into_iter().filter(|&r| !deleted(r)).map(|r| r as i64);
            assert_eq!(values(&batch, &g), kept.collect::<Vec<_>>(), "seed {seed}");
        }
    }
    assert!(ended && expected.is_empty(), "seed {seed}");
    drop(reads);
    assert_eq!(g.io.memory.drawn(), 0, "seed {seed}");
}

#[test]
fn a_short_read_fails_the_live_user() {
    let (g, _) = fixture(4096);
    g.announce(0, Arc::from([1])).unwrap();
    while g.turn().unwrap() {}
    g.next_read(0).unwrap().complete(1, Ok(ByteBuffer::empty()));
    assert!(g.turn().is_err());
    assert!(g.pop().is_err());
    assert!(g.announce(1, Arc::from([1])).is_err());
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn a_late_lane_uses_paid_bytes_until_evicted() {
    let (g, _) = fixture(1 << 20);
    for id in 0..3 {
        g.announce(id, Arc::from([id])).unwrap();
        while g.turn().unwrap() {}
        if id == 1 {
            assert!(g.next_read(0).is_none());
        } else {
            land(g.next_read(0).unwrap());
        }
        while g.turn().unwrap() {}
        let Poll::Ready(Some(out)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(values(&out, &g), [id as i64]);
        drop(out);
        assert!(g.io.memory.drawn() >= 3);
        if id == 1 {
            g.make_room(1 << 20);
            assert_eq!(g.io.memory.drawn(), 0);
        }
    }
    g.end();
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn stall_after_one_delivery_releases_scatter_and_bounds_work() {
    let (g, _) = fixture(1 << 20);
    for id in 0..32 {
        g.announce(id, Arc::from([0; 16])).unwrap();
    }
    g.end();
    for delivered in 0..32 {
        while g.turn().unwrap()
            || g.next_read(0).is_some_and(|read| {
                land(read);
                true
            })
        {}
        if delivered == 1 {
            let order = g.order.lock();
            assert_eq!(order.iter().filter(|b| b.admitted.load(Acquire)).count(), 2);
            for b in order.iter().take(2) {
                assert!(b.output.lock().is_some());
                assert!(b.blocks.lock().is_empty() && b.credit.lock().is_none());
            }
        }
        let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(batch.id, delivered);
    }
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn reservations_follow_waiters_then_the_delivered_allocation() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([0; 128])).unwrap();
    g.end();
    let queued = g.io.memory.drawn();
    while g.turn().unwrap() {}
    let waiting = g.io.memory.drawn();
    assert!(waiting >= queued + 128 * size_of::<Hit>());
    land(g.next_read(0).unwrap());
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    let output = g.io.memory.drawn();
    assert!(output > 0 && output < waiting);
    assert!(g.io.memory.peak() > waiting);
    drop(batch);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn failure_of_a_cancelled_page_leaves_its_neighbour_live() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([0])).unwrap();
    g.announce(2, Arc::from([4])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let old = g.next_read(0).unwrap();
    let live = g.next_read(0).unwrap();
    g.cancel(1);
    old.complete(1, Err(VortexError::external("cancelled page")));
    land(live);
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!((out.id, values(&out, &g)), (2, vec![4]));
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
}

#[test]
fn published_layout_survives_a_tiny_gather_budget() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let schema = DType::Struct(
        StructFields::new(["n"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let bytes = 1 << 16;
    let ty = dtype.clone();
    let parses = Arc::new(AtomicUsize::default());
    let count = parses.clone();
    let layout = Cell::read(Cell::ready(()), move |_| {
        count.fetch_add(1, Relaxed);
        let leaf = ColumnPlan::array(
            3,
            ty.clone(),
            Span {
                object: 0,
                offset: 0,
                len: 3,
            },
            |b| Ok(PrimitiveArray::from_iter(b.iter().copied().map(i64::from)).into_array()),
        )
        .holding_bytes(0, 3, vec![0; bytes].into());
        Ok(Step::Ready(Arc::new(leaf), bytes))
    })
    .keyed::<()>(0, 3, 0);
    let col = ColumnPlan::unopened(3, dtype, layout);
    let plan = Plan::group(3, schema, Children::resident(vec![Arc::new(col)])).unwrap();
    let store = Store::new(bytes * 2);
    let plan = Arc::new(plan);
    for _ in 0..2 {
        let mut config = Config::new(crate::session::new_scan_session());
        config.store = Some(store.clone());
        config.objects = vec![Object {
            name: vec![0],
            revision: vec![1],
        }]
        .into();
        config.memory = 1;
        let g = Gather::open(plan.clone(), vec![0], config).unwrap();
        g.announce(0, Arc::from([1])).unwrap();
        g.end();
        while g.turn().unwrap() {}
        land(g.next_read(0).unwrap());
        while g.turn().unwrap() {}
        let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(values(&batch, &g), [1]);
    }
    assert_eq!(parses.load(Relaxed), 1);
}

#[test]
fn a_single_string_must_not_pin_a_page() {
    let data = VarBinViewArray::from_iter_str(std::iter::repeat_n("x".repeat(64), 16384));
    let ty = DType::Utf8(NonNullable);
    let schema = DType::Struct(StructFields::new(["s"].into(), vec![ty]), NonNullable);
    let col = ColumnPlan::resident(data.into_array());
    let plan = Plan::group(16384, schema, Children::resident(vec![col])).unwrap();
    let config = Config::new(crate::session::new_scan_session());
    let g = Gather::open(Arc::new(plan), vec![0], config).unwrap();
    g.announce(1, Arc::from([5000])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    let mut ctx = g.ctx.clone();
    let a = out.array.execute::<StructArray>(&mut ctx).unwrap();
    let text = a
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)
        .unwrap();
    assert!(
        text.into_array()
            .buffers()
            .into_iter()
            .all(|b| b.backing_capacity() < 16384 * 64)
    );
}

#[test]
fn only_the_delivery_head_can_borrow_even_when_it_is_last_on_disk() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([9])).unwrap();
    g.announce(2, Arc::from([0])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let mut held = g.io.memory.empty();
    assert!(held.extend(g.io.memory.available()));
    let first = g.next_read(0).unwrap();
    assert_eq!(first.span().offset, 3_000_000);
    land(first);
    while g.turn().unwrap() {}
    // Completing the head refunded its slots. Consume those bytes too.
    assert!(held.extend(g.io.memory.available()));
    assert!(g.next_read(1).is_none());
    assert!(matches!(g.pop().unwrap(), Poll::Ready(Some(out)) if out.id == 1));
    land(g.next_read(2).unwrap());
    while g.turn().unwrap() {}
    assert!(matches!(g.pop().unwrap(), Poll::Ready(Some(out)) if out.id == 2));
}

#[test]
fn abandoned_landing_reopens_reader_while_a_peer_is_still_flying() {
    for ok in [true, false] {
        let (g, bell) = fixture(1 << 20);
        for i in 0..3 {
            g.announce(i, Arc::from([i * 3])).unwrap();
        }
        g.end();
        while g.turn().unwrap() {}
        let old = g.next_read(0).unwrap();
        let peer = g.next_read(0).unwrap();
        g.cancel(0);
        let mut held = g.io.memory.empty();
        assert!(held.extend(g.io.memory.available() - 1));
        assert_eq!(g.more_reads(), 0);
        let before = bell.load(Relaxed);
        if ok {
            land(old)
        } else {
            old.complete(1, Err(VortexError::external("abandoned")))
        }
        assert!(bell.load(Relaxed) > before);
        assert_eq!(g.more_reads(), 1);
        assert!(g.next_read(2).is_some());
        drop(peer);
    }
}

#[test]
fn releasing_cache_credit_calls_the_host_outside_the_locks() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0])).unwrap();
    while g.turn().unwrap() {}
    land(g.next_read(0).unwrap());
    while g.turn().unwrap() {}
    drop(g.pop().unwrap());
    let weak = Arc::downgrade(&g);
    let called = Arc::new(AtomicBool::new(false));
    let signal = called.clone();
    let waiter: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let g = weak.upgrade().unwrap();
        assert!(g.order.try_lock().is_some());
        assert!(g.recent.try_lock().is_some());
        signal.store(true, Release);
    });
    let bank = &g.io.memory;
    let Err(w) = bank.take(bank.capacity(), false, &waiter) else {
        panic!()
    };
    w.park();
    g.make_room(bank.capacity());
    assert!(called.load(Acquire));
}

#[test]
fn evictable_credit_does_not_close_the_next_read_seat() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0, 3, 6])).unwrap();
    while g.turn().unwrap() {}
    let first = g.next_read(0).unwrap();
    let second = g.next_read(0).unwrap();
    land(first);
    while g.turn().unwrap() {}
    let mut other = g.io.memory.empty();
    let threshold = g.headroom() + second.span().len as usize;
    assert!(other.extend(g.io.memory.available() - threshold));
    assert_eq!(g.more_reads(), 1);
    let last = g.next_read(1).unwrap();
    assert!(g.recent.lock().is_empty());
    land(last);
    land(second);
}

fn one_column(col: Arc<ColumnPlan>, config: Config) -> Arc<Gather> {
    let ty = DType::Struct(
        StructFields::new(["n"].into(), vec![col.dtype().clone()]),
        NonNullable,
    );
    let plan = Plan::group(col.rows(), ty, Children::resident(vec![col])).unwrap();
    Gather::open(Arc::new(plan), vec![0], config).unwrap()
}

#[test]
fn moved_child_owns_credit_and_queued_reader_rings_the_host() {
    let (sample, _) = fixture(1 << 20);
    let mut config = Config::new(crate::session::new_scan_session());
    let rang = Arc::new(AtomicBool::new(false));
    let heard = rang.clone();
    config.ring = Some(Arc::new(move |seat| {
        assert_eq!(seat, 0);
        heard.store(true, Release)
    }));
    let g = Gather::open(sample.plan.clone(), vec![0], config).unwrap();
    g.announce(0, Arc::from([0, 1])).unwrap();
    assert!(rang.swap(false, AcqRel));
    g.end();
    while g.turn().unwrap() {}
    let q = crate::scan::ReaderQueue::default();
    let read = q.fill(&g).next().unwrap().next_read(&g, 0).unwrap();
    assert_eq!(g.stats().bytes_in_flight, 3);
    rang.store(false, Release);
    land(read);
    assert!(rang.load(Acquire));
    assert_eq!(
        (
            g.stats().reads,
            g.stats().bytes_read,
            g.stats().bytes_in_flight
        ),
        (1, 3, 0)
    );
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    let child = out
        .array
        .execute::<StructArray>(&mut g.ctx.clone())
        .unwrap()
        .unmasked_field(0)
        .clone();
    assert!(g.io.memory.drawn() > 0);
    drop(child);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn codec_panic_is_terminal_even_for_other_workers() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let col = ColumnPlan::array(
        3,
        dtype,
        Span {
            object: 0,
            offset: 0,
            len: 3,
        },
        |_| panic!("bad codec"),
    );
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([0])).unwrap();
    while g.turn().unwrap() {}
    land(g.next_read(0).unwrap());
    assert!(g.turn().is_err());
    assert!(g.turn().is_err());
    assert!(g.pop().is_err());
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn a_nullable_refinement_keeps_the_split_layout_and_absolute_flags() {
    let ty = DType::Primitive(PType::I64, NonNullable);
    let coarse = ColumnPlan::array(
        6,
        ty.clone(),
        Span {
            object: 0,
            offset: 0,
            len: 6,
        },
        |_| panic!("coarse"),
    );
    let layout_ref = Arc::new(Mutex::new(Weak::new()));
    let observed = layout_ref.clone();
    let layout = Cell::read(Cell::ready(()), move |_| {
        let parts =
            (0..2)
                .map(|i| {
                    Arc::new(ColumnPlan::array(
                        3,
                        ty.clone(),
                        Span {
                            object: 0,
                            offset: i * 1_000_000,
                            len: 3,
                        },
                        |b| {
                            Ok(PrimitiveArray::from_iter(b.iter().copied().map(i64::from))
                                .into_array())
                        },
                    ))
                })
                .collect();
        let plan = Arc::new(ColumnPlan::concat(ty.clone(), parts)?);
        *observed.lock() = Arc::downgrade(&plan);
        Ok(Step::Ready(plan, 0))
    });
    let valid = ColumnPlan::resident(
        vortex_array::arrays::BoolArray::from_iter([false, false, false, true, false, true])
            .into_array(),
    );
    let col = ColumnPlan::nullable(Arc::new(coarse.with_refine(layout).unwrap()), valid).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([4, 5, 4])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    assert!(layout_ref.lock().upgrade().is_some());
    let r = g.next_read(0).unwrap();
    assert_eq!(r.span().offset, 1_000_000);
    land(r);
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    let ctx = &mut g.ctx.clone();
    let row = out.array.execute::<StructArray>(ctx).unwrap();
    let a = row.unmasked_field(0);
    assert!(
        a.is_invalid(0, ctx).unwrap()
            && a.is_valid(1, ctx).unwrap()
            && a.is_invalid(2, ctx).unwrap()
    );
    assert_eq!(
        a.clone()
            .execute::<PrimitiveArray>(ctx)
            .unwrap()
            .as_slice::<i64>()[1],
        5
    );
    assert!(layout_ref.lock().upgrade().is_none());
}

#[test]
fn cancelling_one_subscriber_removes_its_private_record_waits() {
    let ty = DType::Primitive(PType::I64, NonNullable);
    let parts = (0..8)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                1,
                ty.clone(),
                Span {
                    object: 0,
                    offset: i * 1_000_000,
                    len: 1,
                },
                |b| Ok(PrimitiveArray::from_iter([i64::from(b[0])]).into_array()),
            ))
        })
        .collect();
    let col = ColumnPlan::concat(ty, parts).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(1, Arc::from([0, 1, 2, 3, 4, 5])).unwrap();
    g.announce(2, Arc::from([7, 7])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let abandoned = g.next_read(0).unwrap();
    g.cancel(1);
    while g.turn().unwrap() {}
    let live = g.next_read(1).unwrap();
    assert_eq!(live.span().offset, 7_000_000);
    assert!(g.next_read(1).is_none());
    live.complete(2, Ok(vec![7u8].into()));
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&out, &g), [7, 7]);
    abandoned.complete(3, Err(VortexError::external("gone")));
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
}

#[test]
fn sparse_vector_releases_the_page_but_pays_for_exported_elements() {
    let elements = PrimitiveArray::from_iter(0..8192i32).into_array();
    let vectors = FixedSizeListArray::try_new(
        elements,
        2,
        vortex_array::validity::Validity::NonNullable,
        4096,
    )
    .unwrap();
    let g = one_column(
        ColumnPlan::resident(vectors.into_array()),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([17, 17])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    let elements = {
        let row = out
            .array
            .execute::<StructArray>(&mut g.ctx.clone())
            .unwrap();
        row.unmasked_field(0)
            .clone()
            .execute::<FixedSizeListArray>(&mut g.ctx.clone())
            .unwrap()
            .elements()
            .clone()
    };
    assert!((16..8192 * 4).contains(&g.io.memory.drawn()));
    let elements = elements
        .execute::<PrimitiveArray>(&mut g.ctx.clone())
        .unwrap();
    assert_eq!(elements.as_slice::<i32>(), &[34, 35, 34, 35]);
    drop(elements);
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn non_head_decode_parks_until_promotion() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0])).unwrap();
    g.announce(1, Arc::from([3])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let head = g.next_read(0).unwrap();
    let tail = g.next_read(0).unwrap();
    let bank = &g.io.memory;
    let mut other = bank.empty();
    assert!(other.extend(bank.available()));
    land(tail);
    while g.turn().unwrap() {}
    assert_eq!(bank.peak(), bank.capacity());
    assert!(!g.parked.is_empty());
    land(head);
    for want in [0, 3] {
        while g.turn().unwrap() {}
        let Poll::Ready(Some(out)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(values(&out, &g), [want]);
    }
    drop(other);
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn a_panicking_landing_callback_aborts_all_workers() {
    let (sample, _) = fixture(1 << 20);
    let mut config = Config::new(crate::session::new_scan_session());
    let armed = Arc::new(AtomicBool::new(false));
    let once = armed.clone();
    config.notify = Arc::new(move || assert!(!once.swap(false, AcqRel)));
    let g = Gather::open(sample.plan.clone(), vec![0], config).unwrap();
    g.announce(0, Arc::from([0])).unwrap();
    while g.turn().unwrap() {}
    let read = g.next_read(0).unwrap();
    armed.store(true, Release);
    land(read);
    assert!(g.pop().is_err());
    assert!(g.turn().is_err());
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn cancellation_during_a_private_decode_does_not_fail_a_shared_block() {
    let target = Arc::new(std::sync::OnceLock::<Weak<Gather>>::new());
    let inside = target.clone();
    let ty = DType::Primitive(PType::I64, NonNullable);
    let bad = Arc::new(ColumnPlan::array(
        1,
        ty.clone(),
        Span {
            object: 0,
            offset: 0,
            len: 1,
        },
        move |_| {
            inside.get().unwrap().upgrade().unwrap().cancel(0);
            Err(VortexError::external("cancelled lane"))
        },
    ));
    let good = ColumnPlan::resident(PrimitiveArray::from_iter([39i64]).into_array());
    let col = ColumnPlan::concat(ty, vec![bad, good]).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    target.set(Arc::downgrade(&g)).unwrap();
    g.announce(0, Arc::from([0])).unwrap();
    g.announce(1, Arc::from([1])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    g.next_read(0).unwrap().complete(1, Ok(vec![0].into()));
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(out.id, 1);
    assert_eq!(values(&out, &g), [39]);
}

#[test]
fn known_future_prefers_the_soonest_page_and_discards_a_dead_one() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([0, 3, 6])).unwrap();
    g.announce(2, Arc::from([1; 16])).unwrap();
    g.announce(3, Arc::from([4; 16])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    while let Some(r) = g.next_read(0) {
        land(r)
    }
    while g.turn().unwrap() {}
    assert_eq!(g.cached.load(Relaxed), 6);
    g.make_room(g.io.memory.available() + 1);
    assert_eq!(g.cached.load(Relaxed), 3);
    drop(g.pop().unwrap());
    while g.turn().unwrap() {}
    assert!(g.next_read(1).is_none());
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&out, &g), [1; 16]);
}

#[test]
fn a_packed_column_uses_its_page_index_before_opening_payload() {
    let ty = DType::Primitive(PType::I64, NonNullable);
    let payload = Cell::read(
        Span {
            object: 0,
            offset: 0,
            len: 6,
        },
        |_| panic!("whole column"),
    );
    let parts = (0..2)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                3,
                ty.clone(),
                Span {
                    object: 0,
                    offset: i * 1_000_000,
                    len: 3,
                },
                |b| Ok(PrimitiveArray::from_iter(b.iter().copied().map(i64::from)).into_array()),
            ))
        })
        .collect();
    let pages = Arc::new(ColumnPlan::concat(ty.clone(), parts).unwrap());
    let col = ColumnPlan::packed(6, ty, payload)
        .with_refine(Cell::ready(pages))
        .unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([4, 5])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let r = g.next_read(0).unwrap();
    assert_eq!(r.span().offset, 1_000_000);
    land(r);
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&out, &g), [4, 5]);
}

#[test]
fn closed_wave_releases_bridged_bytes_before_decode() {
    let ty = DType::Primitive(PType::I64, NonNullable);
    let parts = [0, 4096].map(|offset| {
        Arc::new(ColumnPlan::array(
            1,
            ty.clone(),
            Span {
                object: 0,
                offset,
                len: 1,
            },
            |b| Ok(PrimitiveArray::from_iter([i64::from(b[0])]).into_array()),
        ))
    });
    let col = ColumnPlan::concat(ty, parts.into()).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.io.link.land(4096, 0, 100_000);
    g.announce(0, Arc::from([1, 0])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let before = g.io.memory.drawn();
    let read = g.next_read(0).unwrap();
    assert_eq!(read.span().len, 4097);
    let mut data = vec![0; 4097];
    data[4096] = 1;
    read.complete(1, Ok(data.into()));
    assert_eq!(g.io.memory.drawn(), before + 2);
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&out, &g), [1, 0]);
}

#[test]
fn later_short_read_does_not_hide_a_wider_cached_range() {
    let (g, _) = fixture(1 << 20);
    for (offset, data) in [(0, vec![0, 1, 2, 3, 4, 5]), (1, vec![1])] {
        let span = Span {
            object: 0,
            offset,
            len: data.len() as u32,
        };
        let mut credit = g.io.memory.empty();
        assert!(credit.extend(data.len()));
        let bytes = g.io.paid(g.scope.bind(span), data.into(), credit);
        g.retain(Held::Input(bytes.0), None);
    }
    let bytes = g.scope.resident.as_ref().unwrap()(Span {
        object: 0,
        offset: 2,
        len: 3,
    })
    .unwrap();
    let bank = g.io.memory.clone();
    let crate::plan::Input::Bytes(shared) = bytes.input(true) else {
        panic!()
    };
    drop(g);
    assert_eq!(bank.drawn(), 0);
    assert_eq!(shared.as_slice(), &[2, 3, 4]);
}

#[test]
fn a_gather_finishes_while_a_scan_holds_a_loan() {
    let (g, _) = fixture(1);
    let query = crate::scan::Query {
        rows: None,
        filter: None,
        ordered: true,
        emit: crate::fields::Path::project(g.plan.dtype(), vec![crate::FieldOrdinal(0).into()])
            .unwrap(),
        wanted: crate::scan::Wanted::All,
    };
    let mut config = Config::new(crate::session::new_scan_session());
    config.bank = Some(g.io.memory.clone());
    let scan = crate::scan::Scan::open(g.plan.clone(), query, config).unwrap();
    let mut worker = scan.worker();
    while matches!(worker.step(|| 0).unwrap(), crate::scan::Progress::Continue) {}
    let read = scan.next_read(1).unwrap();
    assert!(g.stats().debt_bytes > 0);
    g.announce(1, Arc::from([2, 0, 2])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    land(g.next_read(2).unwrap());
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!("missing delivery")
    };
    assert_eq!(values(&batch, &g), [2, 0, 2]);
    drop((worker, scan, read, batch));
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn delete_cell_precedes_payload_and_preserves_ordinal_holes() {
    let (source, _) = fixture(1 << 20);
    let deletes = Cell::read(
        Span {
            object: 0,
            offset: 99,
            len: 2,
        },
        |bytes| {
            let set = crate::kernel::RowSet::from_indices(
                bytes.iter().copied().map(u64::from).collect(),
            )?;
            Ok(Step::Ready(set, 16))
        },
    );
    let plan = Plan::deleting(source.plan.clone(), deletes).unwrap();
    let g = Gather::open(
        Arc::new(plan),
        vec![0],
        Config {
            reads: 2,
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
    g.announce(0, Arc::from([8, 2, 8, 4, 0])).unwrap();
    g.announce(1, Arc::from([4, 8])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let r = g.next_read(0).unwrap();
    assert_eq!(r.span().offset, 99);
    assert!(g.next_read(0).is_none());
    r.complete(1, Ok(vec![4, 8].into()));
    while g.turn().unwrap() {}
    while let Some(r) = g.next_read(1) {
        assert_eq!(r.span().offset, 0);
        land(r);
    }
    while g.turn().unwrap() {}
    let Poll::Ready(Some(first)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&first, &g), [2, 0]);
    assert_eq!(first.missing(), [0, 2, 3]);
    let Poll::Ready(Some(second)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(second.array.len(), 0);
    assert_eq!(second.missing(), [0, 1]);
}

#[test]
fn local_delete_flags_under_a_file_delete_keep_physical_positions() {
    let (source, _) = fixture(1 << 20);
    let flags = ColumnPlan::resident(
        vortex_array::arrays::BoolArray::from_iter((0..12).map(|i| i == 2)).into_array(),
    );
    let group = Plan::deletes(source.plan.clone(), flags).unwrap();
    let file = Plan::concat(
        group.dtype().clone(),
        vec![source.plan.clone(), Arc::new(group)],
    )
    .unwrap();
    let set = crate::kernel::RowSet::from_indices(vec![12]).unwrap();
    let plan = Plan::deleting(Arc::new(file), Cell::ready(set)).unwrap();
    let g = Gather::open(
        Arc::new(plan),
        vec![0],
        Config::new(crate::session::new_scan_session()),
    )
    .unwrap();
    g.announce(0, Arc::from([14, 2, 12, 13, 14])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    while let Some(r) = g.next_read(0) {
        land(r)
    }
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&batch, &g), [2, 1]);
    assert_eq!(batch.missing(), [0, 2, 4]);
}

#[test]
fn only_addressed_files_open_and_local_numbers_do_not_alias() {
    let (source, _) = fixture(1 << 20);
    let schema = source.plan.dtype().clone();
    let opens = Arc::new(AtomicUsize::new(0));
    let visits = opens.clone();
    let directory = Directory::lazy(schema.clone(), 1000, move |file| {
        visits.fetch_add(1, Relaxed);
        let schema = schema.clone();
        Cell::read(
            Span {
                object: file as u32,
                offset: 0,
                len: 1,
            },
            move |_| {
                let field = ColumnPlan::array(
                    2,
                    DType::Primitive(PType::I64, NonNullable),
                    Span {
                        object: 0,
                        offset: 0,
                        len: 2,
                    },
                    |b| Ok(PrimitiveArray::from_iter(b.iter().copied().map(i64::from)).into_array()),
                );
                let plan =
                    Plan::group(2, schema.clone(), Children::resident(vec![Arc::new(field)]))?
                        .with_objects([(
                            0,
                            Object {
                                name: file.to_string().into_bytes(),
                                revision: vec![1],
                            },
                        )])?;
                Ok(Step::Ready(Arc::new(plan), 128))
            },
        )
    });
    let mut config = Config::new(crate::session::new_scan_session());
    config.memory = 1 << 20;
    let g = Gather::open(Arc::new(directory), vec![0], config).unwrap();
    assert_eq!(opens.load(Relaxed), 0);
    let ids = (0..32)
        .map(|i| (i * 997 % 1000) * Directory::STRIDE + i % 2)
        .collect::<Vec<_>>();
    g.announce(0, ids.clone().into()).unwrap();
    let mut reads = [0; 2];
    loop {
        while g.turn().unwrap() {}
        let Some(r) = g.next_read(0) else { break };
        let data = if let Some(obj) = r.object() {
            reads[1] += 1;
            let n = std::str::from_utf8(&obj.name)
                .unwrap()
                .parse::<usize>()
                .unwrap() as u8;
            vec![n, n.wrapping_add(1)]
        } else {
            reads[0] += 1;
            vec![0]
        };
        r.complete(1, Ok(data.into()));
    }
    g.end();
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(
        values(&batch, &g),
        ids.iter()
            .map(|i| (i / Directory::STRIDE + i % 2) as u8 as i64)
            .collect::<Vec<_>>()
    );
    assert_eq!(opens.load(Relaxed), 32);
    assert_eq!(reads, [32, 32]);
    assert!(g.stats().peak_bytes <= 1 << 20);
}

#[test]
fn text_scatter_preserves_nulls_and_repeated_long_values() {
    let long = "shared text".repeat(20);
    let chunks = [None, Some(long.as_str())]
        .map(|s| ColumnPlan::resident(VarBinViewArray::from_iter_nullable_str([s]).into_array()));
    let col = ColumnPlan::concat(chunks[0].dtype().clone(), chunks.to_vec()).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(1, Arc::from([1, 0, 1])).unwrap();
    g.announce(2, Arc::from([0, 0])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    let ctx = &mut g.ctx.clone();
    let a = batch.array.execute::<StructArray>(ctx).unwrap();
    let text = a
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(ctx)
        .unwrap();
    assert!(text.is_invalid(1, ctx).unwrap());
    for i in [0, 2] {
        assert_eq!(text.bytes_at(i).as_slice(), long.as_bytes());
    }
    while g.turn().unwrap() {}
    let Poll::Ready(Some(nulls)) = g.pop().unwrap() else {
        panic!()
    };
    let a = nulls.array.execute::<StructArray>(ctx).unwrap();
    assert_eq!(a.len(), 2);
    assert!(a.unmasked_field(0).is_invalid(0, ctx).unwrap());
    assert!(a.unmasked_field(0).is_invalid(1, ctx).unwrap());
}

#[test]
fn discovered_pages_use_the_store_for_scan_and_gather() {
    let (src, _) = fixture(1 << 20);
    let made = Arc::new(AtomicUsize::default());
    let pages = [1, 2].map(|object| {
        let calls = made.clone();
        Cell::read(
            Span {
                object,
                offset: 0,
                len: 1,
            },
            move |bytes| {
                calls.fetch_add(1, Relaxed);
                Ok(Step::Ready(vec![bytes[0]; 49152], 49152))
            },
        )
        .keyed::<Vec<u8>>(object, 1, 0)
    });
    let file = Cell::ready(src.plan.clone());
    let index = Cell::read(file.clone(), move |_| Ok(Step::Ready(pages.clone(), 0)));
    let files = (0..1000)
        .map(|i| {
            let set = Cell::indexed(index.clone(), file.clone(), move |pages, mut found| {
                let Some(page) = found.next() else {
                    return Ok(Step::More(vec![pages[i % 2].clone()]));
                };
                let set = crate::kernel::RowSet::from_indices(vec![u64::from(page[0])])?;
                Ok(Step::Ready(set, 8))
            });
            Cell::ready(Arc::new(Plan::deleting(src.plan.clone(), set).unwrap()))
        })
        .collect();
    let dir = Arc::new(Directory::plan(src.plan.dtype().clone(), files).holding(&index));
    let config = || {
        let mut c = Config::new(crate::session::new_scan_session());
        c.memory = 65536;
        c.store = Some(Store::new(1 << 20));
        c.objects = (0..3)
            .map(|i| crate::plan::Object {
                name: vec![i],
                revision: vec![1],
            })
            .collect();
        c
    };
    let complete = |r: Read| {
        let s = r.span();
        r.complete(1, Ok(vec![1; s.len as usize].into()))
    };
    let query = crate::scan::Query {
        rows: None,
        filter: None,
        ordered: true,
        emit: crate::fields::Path::project(dir.dtype(), vec![crate::FieldOrdinal(0).into()])
            .unwrap(),
        wanted: crate::scan::Wanted::All,
    };
    let scan = crate::scan::Scan::open(dir.clone(), query, config()).unwrap();
    let mut worker = scan.worker();
    let mut count = 0;
    loop {
        match worker.step(|| 0).unwrap() {
            crate::scan::Progress::Done => break,
            crate::scan::Progress::Output(batch) => count += batch.array.len(),
            crate::scan::Progress::Idle => complete(scan.next_read(0).expect("stalled scan")),
            _ => {}
        }
        while let Some(r) = scan.next_read(0) {
            complete(r)
        }
    }
    assert_eq!(count, 11000);
    assert_eq!(made.swap(0, Relaxed), 2);
    let g = Gather::open(dir, vec![0], config()).unwrap();
    for i in 0..1000 {
        let start = i * Directory::STRIDE;
        g.announce(i, Arc::from([start, start + 1])).unwrap();
        loop {
            let mut progress = g.turn().unwrap();
            while let Some(r) = g.next_read(0) {
                complete(r);
                progress = true
            }
            if let Poll::Ready(Some(batch)) = g.pop().unwrap() {
                assert_eq!(batch.missing(), [1]);
                break;
            }
            assert!(progress, "stalled gather");
        }
    }
    assert_eq!(made.load(Relaxed), 2);
}

#[test]
fn a_credit_starved_tail_publishes_once_promoted() {
    let text = "payload".repeat(512);
    let col = VarBinViewArray::from_iter_str([text.as_str()]).into_array();
    let mut config = Config::new(crate::session::new_scan_session());
    config.reads = 3;
    config.memory = 1 << 20;
    let g = one_column(ColumnPlan::resident(col), config);
    for i in 0..3 {
        g.announce(i, Arc::from([0])).unwrap();
    }
    g.end();
    assert!(g.turn().unwrap());
    let mut other = g.io.memory.empty();
    assert!(other.extend(g.io.memory.available()));
    while g.turn().unwrap() {}
    assert_eq!(g.parked.len(), 2);
    drop(other);
    let Poll::Ready(Some(first)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(first.id, 0);
    drop(first);
    // Even if every batch now fits, the wake promotes just the next one.
    while g.turn().unwrap() {}
    assert_eq!(g.parked.len(), 1);
    for id in 1..3 {
        while g.turn().unwrap() {}
        let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(batch.id, id);
    }
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn scatter_keeps_alignment_padding_but_detaches_a_small_slice() {
    let buffer = vortex_buffer::ByteBuffer::copy_from([1u8; 4096]);
    let mut ctx = vortex_array::ExecutionCtx::new(crate::session::new_scan_session());
    let compact = |bytes: vortex_buffer::ByteBuffer, ctx: &mut vortex_array::ExecutionCtx| {
        let data = PrimitiveArray::new(bytes, vortex_array::validity::Validity::NonNullable);
        crate::decode::prepare::compact(data.into_array(), ctx)
            .unwrap()
            .execute::<PrimitiveArray>(ctx)
            .unwrap()
    };
    let whole = compact(buffer.clone(), &mut ctx);
    assert_eq!(whole.as_slice::<u8>().as_ptr(), buffer.as_ptr());
    let part = compact(buffer.slice(0..1), &mut ctx);
    assert_ne!(part.as_slice::<u8>().as_ptr(), buffer.as_ptr());
}

#[test]
fn a_later_batch_can_take_other_lanes_from_a_decoded_block() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([0, 2])).unwrap();
    g.announce(2, Arc::from([1; 16])).unwrap();
    g.end();
    for expected in [vec![0, 2], vec![1; 16]] {
        while g.turn().unwrap()
            || g.next_read(0).is_some_and(|read| {
                land(read);
                true
            })
        {}
        let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
            panic!()
        };
        assert_eq!(values(&batch, &g), expected);
    }
    assert_eq!(g.stats().pages_decoded, 1);
    assert!(matches!(g.pop().unwrap(), Poll::Ready(None)));
    assert_eq!(g.io.memory.drawn(), 0);
}

#[test]
fn a_decoded_column_yields_its_credit_and_can_be_remade() {
    let (g, _) = fixture(1 << 20);
    g.announce(1, Arc::from([0, 2])).unwrap();
    g.announce(2, Arc::from([1; 16])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    land(g.next_read(0).unwrap());
    while g.turn().unwrap() {}
    assert!(matches!(g.pop().unwrap(), Poll::Ready(Some(_))));
    let before = g.io.memory.drawn();
    g.make_room(g.io.memory.capacity());
    assert!(before >= g.io.memory.drawn() + 3 * size_of::<i64>());
    while g.turn().unwrap() {}
    land(g.next_read(1).unwrap());
    while g.turn().unwrap() {}
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&batch, &g), [1; 16]);
    assert_eq!(g.stats().pages_decoded, 2);
}

fn first_wave(g: &Arc<Gather>) {
    while g.turn().unwrap() {}
    while let Some(read) = g.next_read(0) {
        land(read);
    }
    while g.turn().unwrap() {}
}

#[test]
fn open_stream_retires_the_last_decoded_user() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0, 2])).unwrap();
    g.announce(1, Arc::from([1; 16])).unwrap();
    first_wave(&g);
    assert_eq!(g.recent.lock().len(), 1);
    drop(g.pop().unwrap());
    g.cancel(1);
    assert_eq!(g.recent.lock().len(), 0);
}

#[test]
fn head_spends_cached_bytes_before_borrowing() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0, 2])).unwrap();
    g.announce(1, Arc::from([1; 16])).unwrap();
    first_wave(&g);
    let job = Ready::Batch(Arc::downgrade(&g.order.lock()[0]));
    let charge = g.storage(g.io.memory.available() + 1, &job).unwrap();
    assert_eq!(g.io.memory.debt(), 0);
    drop(charge);
}

#[test]
fn endpoints_do_not_request_the_middle() {
    let (g, _) = fixture(1 << 20);
    g.announce(0, Arc::from([0, 2])).unwrap();
    g.announce(1, Arc::from([0; 16])).unwrap();
    first_wave(&g);
    assert_eq!(g.packed.load(Relaxed), 2 * 8);
}

#[test]
fn repeated_projection_decodes_one_field() {
    let (source, _) = fixture(1 << 20);
    let g = Gather::open(
        source.plan.clone(),
        vec![0, 0],
        Config::new(crate::session::new_scan_session()),
    )
    .unwrap();
    g.announce(0, Arc::from([0, 2])).unwrap();
    first_wave(&g);
    assert_eq!(g.stats().pages_decoded, 1);
}

struct RejectMiddle(AtomicUsize);

impl Codec for RejectMiddle {
    type Inputs = Span;
    type Opened = ();

    fn dtype(&self) -> DType {
        DType::Primitive(PType::I64, NonNullable)
    }

    fn open(&self, _: u32, _: Bound<'_, Span>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((), 0))
    }

    fn decode(
        &self,
        run: Run<'_, ()>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<vortex_array::ArrayRef> {
        self.0.fetch_add(1, Relaxed);
        let piece = run.iter().next().unwrap();
        vortex_ensure!(!piece.mask.value(1), "bad middle lane");
        Ok(PrimitiveArray::from_iter([0i64, 2]).into_array())
    }
}

#[test]
fn a_speculative_lane_cannot_fail_the_head() {
    let codec = Arc::new(RejectMiddle(AtomicUsize::default()));
    let leaf = codec.leaf(
        0,
        Span {
            object: 0,
            offset: 0,
            len: 3,
        },
    );
    let g = one_column(
        Arc::new(ColumnPlan::leaf(3, leaf)),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([0, 2])).unwrap();
    g.announce(1, Arc::from([1; 16])).unwrap();
    first_wave(&g);
    let Poll::Ready(Some(batch)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&batch, &g), [0, 2]);
    assert_eq!(codec.0.load(Relaxed), 2);
    g.cancel(1);
}

#[test]
fn a_stream_hands_off_blocks_until_demand_moves() {
    let (g, _) = fixture(1 << 20);
    for id in 0..24 {
        g.announce(id, Arc::from([0, 1, 2])).unwrap();
        if id >= 7 {
            first_wave(&g);
            let Poll::Ready(Some(out)) = g.pop().unwrap() else {
                panic!()
            };
            assert_eq!(out.id, id - 7);
            assert_eq!(values(&out, &g), [0, 1, 2]);
        }
    }
    assert_eq!(g.stats().pages_decoded, 1);
    for id in 17..24 {
        g.cancel(id);
    }
    assert!(g.recent.lock().is_empty());
}

#[test]
fn variable_width_views_must_fit_before_speculation() {
    let data = VarBinViewArray::from_iter_str(std::iter::repeat_n("long string value", 1024));
    let mut config = Config::new(crate::session::new_scan_session());
    config.memory = 4096;
    let g = one_column(ColumnPlan::resident(data.into_array()), config);
    g.announce(0, Arc::from([0, 1023])).unwrap();
    g.announce(1, (1..1023).collect::<Vec<_>>().into()).unwrap();
    first_wave(&g);
    assert!(g.packed.load(Relaxed) < 4096);
    assert!(matches!(g.pop().unwrap(), Poll::Ready(Some(_))));
}

#[test]
fn an_optional_layout_must_beat_the_payload() {
    let payload = Span {
        object: 0,
        offset: 0,
        len: 3,
    };
    let layout = Cell::read(
        Span {
            offset: 100,
            len: 1000,
            ..payload
        },
        |_| panic!("the index costs more than the whole leaf"),
    );
    let col = ColumnPlan::array(3, DType::Primitive(PType::I64, NonNullable), payload, |b| {
        Ok(PrimitiveArray::from_iter(b.iter().copied().map(i64::from)).into_array())
    })
    .with_refine(layout)
    .unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([2])).unwrap();
    g.end();
    while g.turn().unwrap() {}
    let read = g.next_read(0).unwrap();
    assert_eq!(read.span(), payload);
    land(read);
    while g.turn().unwrap() {}
    let Poll::Ready(Some(out)) = g.pop().unwrap() else {
        panic!()
    };
    assert_eq!(values(&out, &g), [2]);
}

#[test]
fn cancellation_cannot_replay_routing() {
    for seed in 0..12 {
        let target = Arc::new(std::sync::OnceLock::<Weak<Gather>>::new());
        let inside = target.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let fail = move |_| {
            observed.fetch_add(1, Relaxed);
            inside.get().unwrap().upgrade().unwrap().cancel(seed % 2);
            Err(VortexError::external("failed child"))
        };
        let ty = DType::Primitive(PType::I64, NonNullable);
        let schema = DType::Struct(
            StructFields::new(["n"].into(), vec![ty.clone()]),
            NonNullable,
        );
        let plan = if seed % 3 == 0 {
            let col = ColumnPlan::lazy(ty, Arc::from([2, 4]), fail).unwrap();
            Plan::group(4, schema, Children::resident(vec![Arc::new(col)])).unwrap()
        } else {
            let child = Arc::new(Plan::group(4, schema.clone(), Children::new(fail)).unwrap());
            if seed % 3 == 1 {
                Plan::unopened(12, schema, Cell::ready(child))
            } else {
                Plan::deleting(child, Cell::ready(RowSet::from_range(1..2))).unwrap()
            }
        };
        let g = Gather::open(
            Arc::new(plan),
            vec![0],
            Config::new(crate::session::new_scan_session()),
        )
        .unwrap();
        target.set(Arc::downgrade(&g)).unwrap();
        g.announce(0, Arc::from([0, 1, 10])).unwrap();
        g.announce(1, Arc::from([seed / 6])).unwrap();
        g.end();
        let error = loop {
            match g.turn() {
                Ok(true) => (),
                Ok(false) => panic!("lost routing error, seed {seed}"),
                Err(e) => break e,
            }
        };
        assert!(error.to_string().contains("failed child"));
        assert_eq!(calls.load(Relaxed), 1, "seed {seed}");
    }
}

#[test]
fn failed_speculation_cannot_subscribe_to_private_flags() {
    let values = Arc::new(ColumnPlan::array(
        3,
        DType::Primitive(PType::I64, NonNullable),
        Cell::ready(()),
        |_| Ok(PrimitiveArray::from_iter([0i64, 1, 2]).into_array()),
    ));
    let flags = ColumnPlan::lazy(DType::Bool(NonNullable), Arc::from([1, 2, 3]), |i| {
        vortex_ensure!(i != 1, "bad speculative flags");
        let input = Span {
            object: 0,
            offset: i as u64 * 1_000_000,
            len: 1,
        };
        let page = Cell::read(input, |_| {
            Ok(Step::Ready(
                ColumnPlan::resident(
                    vortex_array::arrays::BoolArray::from_iter([true]).into_array(),
                ),
                1,
            ))
        });
        Ok(Arc::new(ColumnPlan::packed(
            1,
            DType::Bool(NonNullable),
            page,
        )))
    })
    .unwrap();
    let col = ColumnPlan::nullable(values, Arc::new(flags)).unwrap();
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([2])).unwrap();
    g.announce(1, Arc::from([0, 1].repeat(8))).unwrap();
    while g.turn().unwrap() {}
    let read = g.next_read(0).unwrap();
    assert_eq!(read.span().offset, 2_000_000);
    read.complete(1, Ok(vec![1].into()));
    while g.turn().unwrap() {}
    assert!(g.next_read(1).is_none());
    assert!(matches!(g.pop().unwrap(), Poll::Ready(Some(_))));
}

#[test]
fn generated_epochs() {
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(32, |s| s.parse().unwrap());
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    let session = crate::session::new_scan_session();
    for seed in first..first + count {
        // One coarse leaf or its independently addressable blocks. Each
        // pass takes one lane per block, in shuffled order.
        let blocks = 2 + seed % 17;
        let width = 3 + seed / 17 % 13;
        let leaf = |from: u64, len: u64| {
            let values = PrimitiveArray::from_iter((from..from + len).map(|i| i as i64));
            let array = values.into_array();
            ColumnPlan::array(len, array.dtype().clone(), Cell::ready(array), |a| {
                Ok(a.as_ref().clone())
            })
        };
        let children = (0..blocks)
            .map(|i| Arc::new(leaf(i * width, width)))
            .collect();
        let coarse = leaf(0, blocks * width);
        let fine = ColumnPlan::concat(coarse.dtype().clone(), children).unwrap();
        let page = Arc::new(coarse.with_refine(Cell::ready(Arc::new(fine))).unwrap());
        for size in [blocks, 1] {
            let mut config = Config::new(session.clone());
            config.reads = 1;
            let g = one_column(page.clone(), config);
            let batches = blocks * width / size;
            let batch = |id: u64| {
                (id * size..(id + 1) * size)
                    .map(|i| {
                        let b = (i + seed) % blocks;
                        b * width + (b + i / blocks + seed) % width
                    })
                    .collect::<Vec<_>>()
            };
            // Slide two announcements. With one lane at a time no single
            // window covers a long leaf. Splits must still amortize.
            g.announce(0, batch(0).into()).unwrap();
            for id in 0..batches {
                if id + 1 < batches {
                    g.announce(id + 1, batch(id + 1).into()).unwrap();
                } else {
                    g.end();
                }
                while g.turn().unwrap() {}
                let Poll::Ready(Some(out)) = g.pop().unwrap() else {
                    panic!("stalled epoch {seed}");
                };
                assert_eq!(out.id, id);
                let want = batch(id).into_iter().map(|v| v as i64).collect::<Vec<_>>();
                assert_eq!(values(&out, &g), want);
            }
            let decoded = g.stats().pages_decoded;
            if size == blocks {
                assert_eq!(decoded, 1, "epoch {seed}");
            } else {
                assert!(decoded <= blocks + 1, "epoch {seed} decoded {decoded}");
            }
        }
    }
}

#[test]
fn cancelled_split_cannot_replace_newer_work() {
    let (g, _) = fixture(usize::MAX);
    let key = (0, 0, 3);
    for id in 0..3 {
        g.announce(id, vec![0].into()).unwrap();
    }
    g.cancel(0);
    // Replay publication after a second worker wins the new wave.
    g.retain(Held::Visits(2), Some(key));
    g.retain(Held::Visits(1), Some(key));
    assert!(matches!(g.recent.lock()[&key].0.0, Held::Visits(3)));
    let a = PrimitiveArray::from_iter(0i64..3).into_array();
    g.retain(Held::Column(a, RowSet::from_range(0..3)), Some(key));
    g.retain(Held::Visits(1), Some(key));
    assert!(matches!(g.recent.lock()[&key].0.0, Held::Column(..)));
}

#[test]
fn invalid_views_hidden_by_flags_across_pages() -> VortexResult<()> {
    let ints = |a| ColumnPlan::resident(PrimitiveArray::from_iter(a).into_array());
    let elements = ints([1u64, 2]);
    let page = Arc::new(ColumnPlan::list(
        DType::list(elements.dtype().clone(), NonNullable),
        ints([99, 0]),
        elements,
        Some(ints([99, 2])),
    )?);
    let pages = ColumnPlan::concat(page.dtype().clone(), vec![page.clone(), page])?;
    let flags = ColumnPlan::resident(
        vortex_array::arrays::BoolArray::from_iter([false, true, false, true]).into_array(),
    );
    let col = ColumnPlan::nullable(Arc::new(pages), flags)?;
    let g = one_column(
        Arc::new(col),
        Config::new(crate::session::new_scan_session()),
    );
    g.announce(0, Arc::from([3, 0, 2, 1]))?;
    g.end();
    while g.turn()? {}
    let Poll::Ready(Some(out)) = g.pop()? else {
        panic!()
    };
    let ctx = &mut g.ctx.clone();
    let a = out.array.execute::<StructArray>(ctx)?;
    for (i, valid) in [true, false, false, true].into_iter().enumerate() {
        let row = a.unmasked_field(0).execute_scalar(i, ctx)?;
        assert_eq!(
            row.as_list().elements().map(|a| a.len()),
            valid.then_some(2)
        );
    }
    Ok(())
}

#[test]
fn flags_and_child_inputs_share_the_first_round() -> VortexResult<()> {
    let span = |offset| Span {
        object: 0,
        offset,
        len: 1,
    };
    let bits = Arc::new(ColumnPlan::array(
        2,
        DType::Bool(NonNullable),
        span(0),
        |_| Ok(vortex_array::arrays::BoolArray::from_iter([true, false]).into_array()),
    ));
    let ints =
        |a: &[u64]| ColumnPlan::resident(PrimitiveArray::from_iter(a.iter().copied()).into_array());
    let values = ints(&[11, 12]);
    let ty = values.dtype().clone();
    let keys = Arc::new(ColumnPlan::array(2, ty.clone(), span(1000000), |_| {
        Ok(PrimitiveArray::from_iter([0u64, 99]).into_array())
    }));
    let lists = ColumnPlan::list(
        DType::list(ty.clone(), NonNullable),
        keys.clone(),
        values.clone(),
        Some(ints(&[1, 99])),
    )?;
    let dict = ColumnPlan::dict(keys.clone(), values)?;
    let packed = ColumnPlan::packed(
        2,
        ty.clone(),
        Cell::read(span(1000000), move |_| {
            Ok(Step::Ready(
                ColumnPlan::resident(PrimitiveArray::from_iter([0u64, 2]).into_array()),
                0,
            ))
        }),
    );
    let concat = ColumnPlan::concat(ty, vec![keys])?;
    let mut first = vec![];
    for child in [lists, dict, packed, concat] {
        let col = ColumnPlan::nullable(Arc::new(child), bits.clone())?;
        let mut config = Config::new(crate::session::new_scan_session());
        config.reads = 8;
        let g = one_column(Arc::new(col), config);
        let q = Query {
            rows: None,
            ordered: true,
            filter: None,
            wanted: Wanted::All,
            emit: Path::project(g.plan.dtype(), vec![FieldOrdinal(0).into()])?,
        };
        let mut config = Config::new(crate::session::new_scan_session());
        config.reads = 8;
        let scan = Scan::open(g.plan.clone(), q, config)?;
        let mut worker = scan.worker();
        while matches!(worker.step(|| 0)?, Progress::Continue) {}
        let reads: Vec<_> = std::iter::from_fn(|| scan.next_read(0)).collect();
        assert_eq!(reads.len(), 2);
        for r in reads {
            r.complete(1, Ok(vec![0].into()));
        }
        g.announce(0, Arc::from([0, 1]))?;
        g.end();
        while g.turn()? {}
        let reads: Vec<_> = std::iter::from_fn(|| g.next_read(0)).collect();
        first.push(reads.len());
        for read in reads {
            read.complete(1, Ok(vec![0].into()));
        }
    }
    assert_eq!(first, [2; 4]);
    Ok(())
}

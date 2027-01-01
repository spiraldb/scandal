use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use crate::session::new_scan_session;
use futures::FutureExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Cell, Span, Step};
use crate::scan::Memory;
use crate::seam::{Load, Object, load};
use crate::values::Store;
use scandal_core::{Estimate, Link};

fn part(object: u32, offset: u64, len: u32) -> Span {
    Span {
        object,
        offset,
        len,
    }
}

fn objects(n: usize) -> Vec<Object> {
    (0..n)
        .map(|i| Object {
            name: format!("part-{i}").into_bytes(),
            revision: b"v1".to_vec(),
        })
        .collect()
}

#[test]
fn only_required_bytes_join_across_cells_and_keep_argument_order() -> VortexResult<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let shared = Cell::read(part(0, 4, 2), move |bytes| {
        count.fetch_add(1, SeqCst);
        Ok(Step::Ready(bytes[1], 1))
    });
    let root = Cell::read(
        (part(0, 8, 1), (shared.clone(), (part(0, 2, 2), shared))),
        |(a, (b, (c, d)))| Ok(Step::Ready([a[0], *b, c[1], *d], 4)),
    );
    let mut reads = vec![];
    let result = load(&root, &new_scan_session(), |span| {
        reads.push(span);
        Ok(ByteBuffer::from(
            (span.offset..span.offset + u64::from(span.len))
                .map(|i| i as u8)
                .collect::<Vec<_>>(),
        ))
    })?;
    reads.sort();
    assert_eq!(reads, [part(0, 2, 4), part(0, 8, 1)]);
    assert_eq!(*result, [8, 5, 3, 5]);
    assert_eq!(calls.load(SeqCst), 1);
    Ok(())
}

#[test]
fn more_keeps_previous_inputs_and_only_reads_the_missing_union() -> VortexResult<()> {
    let root = Cell::read(
        (Cell::ready(7), vec![part(0, 0, 2)]),
        |(tag, parts)| match parts.len() {
            1 => Ok(Step::More(vec![part(0, 3, 2), part(0, 1, 2)])),
            3 => Ok(Step::More(vec![part(0, 0, 5)])),
            _ => Ok(Step::Ready(
                (*tag, parts.map(|p| p.to_vec()).collect::<Vec<_>>()),
                0,
            )),
        },
    );
    let mut reads = vec![];
    let result = load(&root, &new_scan_session(), |s| {
        reads.push(s);
        Ok(ByteBuffer::copy_from(
            &b"abcde"[s.offset as usize..][..s.len as usize],
        ))
    })?;
    assert_eq!(reads, [part(0, 0, 2), part(0, 2, 3)]);
    assert_eq!(
        *result,
        (
            7,
            vec![
                b"ab".to_vec(),
                b"de".to_vec(),
                b"bc".to_vec(),
                b"abcde".to_vec()
            ]
        )
    );
    Ok(())
}

#[test]
fn a_slow_read_holds_up_neither_the_others_nor_the_order() -> VortexResult<()> {
    let roots = (0..9)
        .map(|i| Cell::read(part(i, 4, 1), |b| Ok(Step::Ready(b[0], 1))))
        .collect::<Vec<_>>();
    let root = Cell::read(roots, |parts| {
        Ok(Step::Ready(parts.map(|p| *p).collect::<Vec<_>>(), 9))
    });
    let mut bind = Load::new(&root, &new_scan_session(), &objects(9));
    assert!(
        bind.next_read().is_none(),
        "nothing is known before the first step"
    );
    assert!(bind.step()?.is_none());
    let slow = bind.next_read().unwrap();
    let mut calls = 1;
    loop {
        // What is under way is not asked for again.
        assert!(bind.step()?.is_none());
        let Some(read) = bind.next_read() else { break };
        let span = read.span();
        assert_ne!(span, slow.span());
        calls += 1;
        read.complete(0, Ok(ByteBuffer::from(vec![span.object as u8])));
    }
    let span = slow.span();
    slow.complete(0, Ok(ByteBuffer::from(vec![span.object as u8])));
    assert_eq!(calls, 9);
    assert_eq!(*bind.step()?.unwrap(), (0..9).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn required_failures_keep_the_kind_source_and_cause() {
    let session = new_scan_session();
    let files = objects(2);
    let bad = Cell::<u8>::keyed_range(part(1, 20, 2), (), |_, _| Err(vortex_err!("bad magic")));
    let root = Cell::<()>::read(bad, |_| panic!("failed input ran its parent"));
    for (reply, expected) in [
        (Ok(ByteBuffer::zeroed(2)), "bad magic"),
        (Ok(ByteBuffer::zeroed(1)), "short read"),
        (Err(vortex_err!("disk error")), "disk error"),
    ] {
        let error = Load::new(&root, &session, &files)
            .with_store(
                Some(Store::new(1024)),
                Estimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(|_| reply.clone(), || unreachable!())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(expected) && error.contains("part-1"),
            "{error}"
        );
    }
}

#[test]
fn empty_more_and_panics_are_named_failures() {
    let empty = Cell::<()>::read(vec![part(0, 0, 1)], |_| Ok(Step::More(vec![])));
    let panic = Cell::<()>::read(part(0, 0, 1), |_| panic!("parser"));
    for (root, kind) in [(empty, "named nothing"), (panic, "panicked")] {
        let error = Load::new(&root, &new_scan_session(), &objects(1))
            .run(|_| Ok(ByteBuffer::zeroed(1)), || unreachable!())
            .unwrap_err()
            .to_string();
        assert!(error.contains(kind) && error.contains("part-0"), "{error}");
    }
}

#[test]
fn more_can_use_another_revision_but_cannot_read_an_unknown_source() -> VortexResult<()> {
    let mut files = objects(2);
    files[1].name = files[0].name.clone();
    files[1].revision = b"v2".to_vec();
    let root = Cell::read((part(0, 0, 1), None::<Span>), |(a, b)| match b {
        None => Ok(Step::More(part(1, 0, 1))),
        Some(b) => Ok(Step::Ready((a[0], b[0]), 2)),
    });
    let session = new_scan_session();
    let read = |s: Span| Ok(ByteBuffer::from(vec![s.object as u8]));
    assert_eq!(
        *Load::new(&root, &session, &files).run(read, || unreachable!())?,
        (0, 1)
    );
    let error = Load::new(&root, &session, &files[..1])
        .run(read, || unreachable!())
        .unwrap_err()
        .to_string();
    assert!(error.contains("unknown object 1"), "{error}");
    Ok(())
}

#[test]
fn keyed_followups_stay_on_the_pinned_object_after_renumbering() -> VortexResult<()> {
    let store = Store::new(1024);
    let mut files = objects(2);
    let mut reads = vec![];
    for object in [1, 0] {
        let root = Cell::keyed(part(object, 0, 1), (), |(header, mut more), _, _| {
            let Some(payload) = more.next() else {
                return Ok(Step::More(vec![part(0, header[0].into(), 1)]));
            };
            Ok(Step::Ready(payload[0], 1))
        });
        let value = Load::new(&root, &new_scan_session(), &files)
            .with_store(
                Some(Arc::clone(&store)),
                Estimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |span| {
                    reads.push(span);
                    Ok(vec![if span.offset == 0 { 3 } else { 42 }].into())
                },
                || unreachable!(),
            )?;
        assert_eq!(*value, 42);
        files.swap(0, 1);
    }
    assert_eq!(reads, [part(1, 0, 1), part(1, 3, 1)]);
    Ok(())
}

#[test]
fn a_read_keeps_the_load_clock_until_completion() -> VortexResult<()> {
    let ticks = Arc::new(AtomicUsize::new(0));
    let clock = ticks.clone();
    let cell = Cell::read(part(0, 1, 1), |bytes| Ok(Step::Ready(bytes[0], 1)));
    let mut load = Load::new(&cell, &new_scan_session(), &[]).with_store(
        None,
        Estimate::LOCAL_DISK,
        Arc::new(move || clock.fetch_add(1, SeqCst) as u64),
        Default::default(),
    );
    assert!(load.step()?.is_none());
    let read = load.next_read().unwrap();
    drop(load);
    assert_eq!(ticks.load(SeqCst), 1);
    read.complete(0, Ok(vec![42].into()));
    assert_eq!(ticks.load(SeqCst), 2);
    assert_eq!(Arc::strong_count(&ticks), 1);
    Ok(())
}

#[test]
fn dropping_a_bind_read_returns_it_to_its_load() -> VortexResult<()> {
    let cell = Cell::read(part(0, 1, 1), |bytes| Ok(Step::Ready(bytes[0], 1)));
    let mut bind = Load::new(&cell, &new_scan_session(), &objects(1));
    assert!(bind.step()?.is_none());
    drop(bind.next_read().unwrap());
    let retry = bind.next_read().unwrap();
    assert_eq!(retry.span(), part(0, 1, 1));
    retry.complete(0, Ok(vec![42].into()));
    assert_eq!(*bind.step()?.unwrap(), 42);
    Ok(())
}

#[test]
fn a_supplied_suffix_pays_memory_but_only_the_original_trip() -> VortexResult<()> {
    let suffix = part(0, 8, 2);
    let root = Cell::read(suffix, |b| Ok(Step::Ready(b.clone(), 2)));
    let bank = Memory::new(1);
    let link = Arc::new(Link::new(Estimate::OBJECT_STORE));
    link.land(2, 1, 30_000_001);
    let mut load = Load::with_bank(&root, &new_scan_session(), &[], bank.clone(), || {}).with_link(
        None,
        link.clone(),
        Arc::new(|| panic!("unexpected trip")),
        Default::default(),
    );
    load.supply(suffix, vec![3, 4].into());
    let view = load.run(|_| unreachable!(), || unreachable!())?;
    assert_eq!(view.as_slice(), &[3, 4]);
    assert_eq!(link.mean_ns(), 30_000_000);
    assert_eq!(bank.drawn(), 2);
    drop(view);
    assert_eq!(bank.drawn(), 0);
    Ok(())
}

#[test]
fn a_failed_read_is_visible_when_its_refund_wakes_a_waiter() -> VortexResult<()> {
    let cell = Cell::read(part(0, 0, 1), |_| Ok(Step::Ready((), 0)));
    let bank = Memory::new(1);
    let mut load = Load::with_bank(&cell, &new_scan_session(), &[], bank.clone(), || {});
    assert!(load.step()?.is_none());
    let read = load.next_read().unwrap();
    let io = load.io.clone();
    let wakes = Arc::new(AtomicUsize::new(0));
    let count = wakes.clone();
    let waiter: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let requests = io.try_lock().expect("refund under the requests lock");
        assert!(requests.flying.is_empty() && requests.completed[0].1.is_err());
        count.fetch_add(1, SeqCst);
    });
    assert!(!bank.available_or_wait(&waiter));
    read.complete(0, Err(vortex_err!("read failed")));
    assert_eq!(wakes.load(SeqCst), 1);
    Ok(())
}

#[test]
fn bind_pays_for_joined_bytes_through_the_last_view() -> VortexResult<()> {
    let cell = Cell::read((part(0, 0, 3), part(0, 3, 2)), |(a, _)| {
        Ok(Step::Ready(a.clone(), 0))
    });
    let bank = Memory::new(1);
    let mut load = Load::with_bank(&cell, &new_scan_session(), &[], bank.clone(), || {});
    assert!(load.step()?.is_none());
    assert_eq!(bank.drawn(), 0);
    let read = load.next_read().unwrap();
    assert_eq!(bank.debt(), 4);
    drop(read);
    assert_eq!(bank.drawn(), 0);
    let view = load.run(
        |s| Ok(ByteBuffer::zeroed(s.len as usize)),
        || unreachable!(),
    )?;
    assert_eq!((view.len(), bank.drawn()), (3, 5));
    drop(view);
    assert_eq!(bank.drawn(), 0);
    Ok(())
}

#[test]
fn a_synchronous_bind_is_independent_of_other_clients() -> VortexResult<()> {
    let bank = Memory::new(1);
    let hold = bank.borrow(2);
    let root = Cell::read(part(0, 0, 2), |b| Ok(Step::Ready(b[0], 1)));
    let load = Load::with_bank(&root, &new_scan_session(), &[], bank.clone(), || {});
    let value = load.run(|_| Ok(vec![42, 1].into()), || unreachable!())?;
    assert_eq!(*value, 42);
    assert_eq!(bank.drawn(), 2);
    drop(hold);
    assert_eq!(bank.drawn(), 0);
    Ok(())
}

#[test]
fn only_a_pinned_value_crosses_binds_and_leaves_its_read_credit_behind() -> VortexResult<()> {
    let bank = Memory::new(8);
    let store = Store::new(usize::MAX);
    let mut reads = 0;
    for (version, part_id, expected) in [
        (Some(1), 0, 1),
        (Some(1), 0, 1),
        (Some(1), 1, 2),
        (Some(2), 0, 3),
        (None, 0, 4),
        (None, 0, 5),
    ] {
        let root = Cell::keyed_range(part(0, 0, 10), part_id, |b, _| {
            Ok(Step::Ready(b.slice_unaligned(2..3), 10))
        });
        let objects = [Object {
            name: vec![1],
            revision: version.into_iter().collect(),
        }];
        let view = Load::with_bank(&root, &new_scan_session(), &objects, bank.clone(), || {})
            .with_store(
                Some(store.clone()),
                Estimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |_| {
                    reads += 1;
                    Ok(vec![reads; 10].into())
                },
                || unreachable!(),
            )?;
        assert_eq!((reads, view[0], bank.drawn()), (expected, expected, 0));
    }
    Ok(())
}

#[test]
fn siblings_share_a_decode_but_an_unpolled_bind_cannot_block_another() -> VortexResult<()> {
    let child = || Cell::keyed_range(part(0, 0, 1), (), |bytes, _| Ok(Step::Ready(bytes[0], 1)));
    let root = Cell::read((child(), child()), |(a, b)| {
        assert!(Arc::ptr_eq(&a, &b));
        Ok(Step::Ready(*a + *b, 1))
    });
    let store = Store::new(usize::MAX);
    let open = || {
        Load::new(
            &root,
            &new_scan_session(),
            &[Object {
                name: vec![1],
                revision: vec![1],
            }],
        )
        .with_store(
            Some(store.clone()),
            Estimate::LOCAL_DISK,
            Arc::new(|| 0),
            Default::default(),
        )
    };
    let mut parked = open();
    assert!(parked.step()?.is_none());
    let pending = parked.next_read().unwrap();
    let result = open().run(|_| Ok(vec![3].into()), || unreachable!())?;
    assert_eq!(*result, 6);
    drop(pending);
    assert_eq!(*parked.step()?.unwrap(), 6);
    assert_eq!(*open().step()?.unwrap(), 6);
    Ok(())
}

#[test]
fn pinned_load_issues_the_revision_it_uses_for_reuse() -> VortexResult<()> {
    let files = crate::files::Files::<_, ()>::new(vec![1], |_| vec![1]);
    files.publish(0, vec![7]);
    let root = Cell::read(part(0, 0, 1), |_| Ok(Step::Ready((), 0)));
    let mut load = Load::new(&root, &new_scan_session(), &[]).with_store(
        None,
        Estimate::LOCAL_DISK,
        Arc::new(|| 0),
        files.pinned.clone(),
    );
    assert!(load.step()?.is_none());
    let read = load.next_read().unwrap();
    assert_eq!(read.object().unwrap().revision, [7]);
    files.span(&read)?;
    Ok(())
}

#[test]
fn only_started_calls_have_credit_even_with_a_slow_first_read() {
    let roots = (0..3)
        .map(|i| Cell::read(part(i, 0, 1), |b| Ok(Step::Ready(b[0], 1))))
        .collect::<Vec<_>>();
    let root = Cell::read(roots, |_| Ok(Step::Ready((), 0)));
    let bank = Memory::new(3);
    let load = Load::with_bank(&root, &new_scan_session(), &objects(3), bank.clone(), || {});
    let started = AtomicUsize::new(0);
    let call = load.run_async(
        |_| async {
            let n = started.fetch_add(1, SeqCst);
            assert_eq!(bank.available(), 2 - n);
            futures::future::pending().await
        },
        futures::future::pending,
    );
    assert_eq!(bank.available(), 3);
    assert!(call.now_or_never().is_none());
    assert_eq!(started.load(SeqCst), 3);
    assert_eq!(bank.available(), 3);
}

#[test]
fn dropped_and_supplied_bytes_change_the_next_join() -> VortexResult<()> {
    let root = Cell::read((part(0, 0, 2), part(0, 2, 2)), |_| Ok(Step::Ready((), 0)));
    let mut load = Load::new(&root, &new_scan_session(), &objects(1));
    assert!(load.step()?.is_none());
    let first = load.next_read().unwrap();
    assert_eq!(first.span(), part(0, 0, 4));
    drop(first);
    load.supply(part(0, 1, 2), vec![1, 2].into());
    let a = load.next_read().unwrap();
    let b = load.next_read().unwrap();
    assert_eq!(a.span(), part(0, 0, 1));
    assert_eq!(b.span(), part(0, 3, 1));
    assert!(load.next_read().is_none());
    b.complete(0, Ok(vec![3].into()));
    a.complete(0, Ok(vec![0].into()));
    assert!(load.step()?.is_some());
    Ok(())
}

#[test]
fn a_pull_takes_the_first_connected_unpaid_bytes() {
    let ranges = (0..5)
        .flat_map(|i| (i + 1..=5).map(move |j| part(0, i, (j - i) as u32)))
        .collect::<Vec<_>>();
    for &a in &ranges {
        for &b in &ranges {
            let mut needs = [a, b];
            needs.sort_unstable();
            for mask in 0..32 {
                let paid = (0..5)
                    .filter(|x| mask & (1 << x) != 0)
                    .map(|x| part(0, x, 1))
                    .collect();
                let due = |i: &u64| {
                    mask & (1 << i) == 0
                        && needs.iter().any(|s| (s.offset..super::end(s)).contains(i))
                };
                let want = (0..5)
                    .find(due)
                    .map(|x| part(0, x, (x..5).take_while(due).count() as u32));
                assert_eq!(super::first(&needs, paid), want, "{needs:?} minus {mask:b}");
            }
        }
    }
}

#[test]
fn colliding_options_and_distinct_parsers_isolate_siblings_and_scans() -> VortexResult<()> {
    #[derive(Eq, PartialEq, Ord, PartialOrd)]
    struct Scale(u8);

    impl Hash for Scale {
        fn hash<H: Hasher>(&self, _: &mut H) {}
    }

    let store = Store::with_workers(1 << 20, 4);
    let mut reads = 0;
    let span = part(0, 0, 1);
    let scaled = |factor| {
        Cell::keyed_range(span, Scale(factor), |b, scale| {
            Ok(Step::Ready(b[0] * scale.0, 1))
        })
    };
    for (a, b) in [(2, 3), (3, 2)] {
        let plus = Cell::keyed_range(span, Scale(2), |b, scale| {
            Ok(Step::Ready(b[0] + scale.0, 1))
        });
        let root = Cell::read((scaled(a), (scaled(b), plus)), |(x, (y, z))| {
            Ok(Step::Ready([*x, *y, *z], 3))
        });
        let got = Load::new(&root, &new_scan_session(), &objects(1))
            .with_store(
                Some(Arc::clone(&store)),
                Estimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |_| {
                    reads += 1;
                    Ok(vec![5].into())
                },
                || unreachable!(),
            )?;
        assert_eq!(*got, [5 * a, 5 * b, 7]);
    }
    assert_eq!(reads, 1);
    assert!(store.hits() >= 3);
    Ok(())
}

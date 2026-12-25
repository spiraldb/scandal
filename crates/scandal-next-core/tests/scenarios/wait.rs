use super::*;

#[test]
fn a_dependency_diamond_is_not_a_cycle() {
    let child = Cell::new([Bytes(span(1))], |_| ready(33));
    let parent = Cell::new([Required(child.clone())], |args| {
        assert_eq!(args.values[0].unwrap().downcast_ref::<u64>(), Some(&33));
        ready(22)
    });
    let batch = Cell::new([Required(parent), Required(child)], |args| {
        let values: Vec<_> = args.values.iter().map(|v| *v.unwrap().downcast_ref::<u64>().unwrap()).collect();
        assert_eq!(values, [22,33]);
        ready(1)
    });
    let mut w = World::new(Plan::batch(1,batch));
    w.finish();
    assert_eq!(w.disk.issued, [span(1)]);
}

#[test]
fn only_the_last_private_input_readies_the_job() {
    orders(3, |order| {
        let cell = Cell::new((1..=3).map(|i| Bytes(span(i))), |args| {
            assert_eq!(args.bytes.len(), 3);
            ready(1)
        });
        let mut w = World::new(Plan::batch(1,cell));
        w.drain();
        for (i,&id) in order.iter().enumerate() {
            w.land(id,None);
            w.drain();
            assert_eq!(w.done, i == 2);
        }
        w.finish();
        assert_eq!(w.values, [1]);
    });
}

#[test]
fn publication_selects_one_worker_and_end_reaches_every_sleeper() {
    for active in [0,1] {
        let mut w = World::new(batch(1,1));
        w.drain();
        let scan = w.scan.clone();
        let mut keys = [0,1].map(|i| {
            let Turned::Idle(key) = scan.turn(&mut Worker::new(i),0,&mut w.disk) else { panic!() };
            Some(key)
        });
        w.land(1,None);
        assert_eq!(keys.iter().flatten().filter(|k| !k.waiting()).count(), 1);
        drop(keys[active].take());
        while w.turn(active,false) {}
        assert!(keys.iter().flatten().all(|k| !k.waiting()));
        assert!(w.done);
        assert_eq!(w.rows, [(0,1)]);
    }
}

#[test]
fn cancellation_races_a_failed_arrival() {
    for first in [false, true] {
        let mut w = World::new(batch(1,1));
        w.drain();
        if first { w.scan.cancel(28); }
        w.land(1,Some(29));
        w.drain();
        w.scan.cancel(28);
        w.finish();
        assert_eq!(w.error, Some(if first { 28 } else { 29 }));
    }
}

#[test]
fn cancel_and_completion_have_one_terminal_result() {
    for steps in 0..6 {
        let mut w = World::new(batch(1,1));
        w.drain();
        w.land(1,None);
        for _ in 0..steps { w.turn(0,false); }
        w.scan.cancel(28);
        w.finish();
        assert!(matches!((w.rows.as_slice(), w.error), ([], Some(28)) | ([(0,1)], None)));
    }
}

#[test]
fn an_old_failure_cannot_wake_a_new_wait() {
    let root = Plan::batch(1, read(3)).after(read(1)).offering(read(2));
    let mut w = World::new(root);
    w.drain();
    w.land(1,None);
    w.drain();
    w.land(2,Some(256));
    w.drain();
    assert!(!w.done);
    w.finish();
    assert_eq!(w.values, [3]);
}

#[test]
fn two_readers_follow_the_split_remainder() {
    orders(2, |order| {
        let mut w = World::new(Plan::pair(batch(1,1), batch(2,2)));
        w.drain();
        for &i in order { w.land(i,None); w.drain(); }
        w.finish();
        assert_eq!(w.values,[1,2]);
    });
}

#[test]
fn arrival_after_done_needs_no_more_turns_for_credit() {
    let mut w = World::new(Plan::batch(1,read(1)).offering(read(2)));
    w.drain();
    w.land(1,None);
    w.drain();
    assert!(w.done);
    w.land(2,None);
    let balance = {
        let bank = w.bank.lock().unwrap();
        (bank.drawn(), bank.taken())
    };
    assert_eq!(balance, (0,0));
}

#[test]
fn concurrent_asks_and_landings_publish_once_and_in_order() {
    for _ in 0..32 {
        let shared = read(1);
        let leaf = |end| Plan::batch(end, Cell::new([
            Required(shared.clone()), Bytes(span(2)), Bytes(span(3)),
        ], move |args| {
            assert_eq!(args.values[0].unwrap().downcast_ref::<u64>(), Some(&1));
            assert_eq!(args.bytes.len(), 2);
            ready(end)
        }));
        let plan = (1..=16).map(leaf).reduce(Plan::pair).unwrap().holding(shared);
        let scan = Scan::configured(plan,budget(4096,128),None,true,Config { workers: 4, ..Config::default() });
        let rows = Mutex::new(vec![]);
        std::thread::scope(|scope| {
            let joins: Vec<_> = (0..4).map(|i| {
                let scan = &scan;
                let rows = &rows;
                scope.spawn(move || {
                    let mut disk = Disk::default();
                    let mut worker = Worker::new(i);
                    for _ in 0..10000 {
                        let state = scan.turn(&mut worker,0,&mut disk);
                        if i == 0 || state == Turned::Done {
                            let mut delivered = rows.lock().unwrap();
                            while let Some(b) = scan.next() { delivered.push(b.unwrap().at); }
                        }
                        while let Some(read) = disk.air.pop_back() {
                            scan.land(read,Ok(Arc::from([0u8;8])),0);
                        }
                        match state {
                            Turned::Done => return disk.issued,
                            Turned::Idle(_) => std::thread::yield_now(),
                            _ => {}
                        }
                    }
                    panic!("no end");
                })
            }).collect();
            let mut reads: Vec<_> = joins.into_iter().flat_map(|j| j.join().unwrap()).collect();
            reads.sort();
            assert_eq!(reads,[span(1),span(2),span(3)]);
        });
        let rows = rows.into_inner().unwrap();
        assert_eq!(rows,(0..16).collect::<Vec<_>>());
    }
}

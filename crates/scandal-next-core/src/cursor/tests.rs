use super::*;
use crate::toy::Toy;

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn sleeping_seats_and_successors() {
    for workers in [1,2,8,32] {
        let threads: Arc<Vec<OnceLock<std::thread::Thread>>> =
            Arc::new((0..workers).map(|_| OnceLock::new()).collect());
        let wake = threads.clone();
        let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![vec![]; workers], move |i| wake[i].get().unwrap().unpark(),
                               0, 0..8191, 1,0));
        std::thread::scope(|scope| {
            for seat in 0..workers {
                let mut worker = scan.seat().unwrap();
                let thread = &threads[seat];
                scope.spawn(move || {
                    thread.set(std::thread::current()).unwrap();
                    let mut seed = seat+1;
                    loop {
                        match worker.run_one( |op,r,s,_| {
                            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                            if seed % 3 == 0 { std::thread::yield_now() }
                            s.extend(r.map(|i| i+op*8191));
                            Ok(())
                        }, |op,push| if *op == 0 { push(1,0..257,3) }) {
                            Poll::Pending => std::thread::park(),
                            Poll::Ready(Ok(true)) if seat == 1 => break,
                            Poll::Ready(Ok(true)) => (),
                            Poll::Ready(Ok(false)) => break,
                            _ => panic!(),
                        }
                    }
                });
            }
        });
        let mut all: Vec<_> = Arc::into_inner(scan).unwrap().into_seats().flatten().collect();
        all.sort_unstable();
        assert_eq!(all, (0..8448).collect::<Vec<_>>());
    }
}

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn panic_ends_before_last() {
    let scan = Cursor::<_,_,Toy>::new(vec![()], |_| {}, (), 0..1, 1,0);
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = scan.run(0,|_,_|false, |_,_,_,_| panic!(), |_,_| unreachable!());
    })).is_err());
    assert_eq!(scan.end.load(Acquire), CANCELLED);
    assert_eq!(scan.live.load(Acquire), 0);
}

#[cfg(all(loom,feature="loom"))]
mod models {
    use super::*;
    use loom::thread;
    use std::sync::atomic::AtomicUsize as Count;

    fn check(f: impl Fn() + Send + Sync + 'static) {
        let count = Arc::new(Count::new(0));
        let n = count.clone();
        loom::model(move || {
            n.fetch_add(1, Relaxed);
            f()
        });
        eprintln!("{} schedules", count.load(Relaxed));
        assert!(count.load(Relaxed)>1);
    }

    #[test]
    fn loom_last_cover() {
        check(|| {
            let pages:Arc<[_]> = Arc::from([Arc::from([Slot::<()>::new(5..12)])]);
            let left = Stretch::new(5..9,pages.clone());
            let right = Stretch::new(9..12,pages);
            let done = Arc::new(AtomicUsize::new(0));
            let d = done.clone();
            let t = thread::spawn(move || left.settle((), |_,r| { d.fetch_add(r.len(),Relaxed); }));
            right.settle((),|_,r| { done.fetch_add(r.len(),Relaxed); });
            t.join().unwrap();
            assert_eq!(done.load(Acquire),1);
        });
    }

    #[test]
    fn loom_landing_holds_end() {
        check(|| {
            let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![()], |_| {}, 0,0..1,1,1));
            let mut worker = scan.seat().unwrap();
            let input: Input<Arc<[u8]>> = Arc::new(Slot::new(0..1));
            let target = input.clone();
            let n = Arc::new(AtomicUsize::new(0));
            let seen = n.clone();
            let t = thread::spawn(move || {
                seen.store(1,Relaxed);
                target.land(Arc::from([1]),|resume| resume());
            });
            let first = worker.run_io(|_,_|true,|_,_,_,_,after,_| {
                after(Some(1),0,&[input],&mut |_| {});
                Ok(())
            },|_,_| {});
            assert!(matches!(first,Poll::Ready(Ok(true))));
            let mut run = || worker.run_one(|op,_,_,_| {
                assert_eq!(*op,1);
                assert_eq!(n.load(Acquire),1);
                let strip = Stretch::<()>::new(0..1,Arc::default());
                strip.settle((),|_,_| unreachable!());
                scan.delivered(&strip);
                Ok(())
            }, |_,_| {});
            let second = run();
            assert!(!matches!(second,Poll::Ready(Ok(false)) | Poll::Ready(Err(_))));
            t.join().unwrap();
            if second.is_pending() { assert!(matches!(run(),Poll::Ready(Ok(true)))) }
            assert!(matches!(run(),Poll::Ready(Ok(false))));
        });
    }

    #[test]
    fn loom_cancel_finish() {
        check(|| {
            let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![()], |_| {}, (), 0..1,1,0));
            let s = scan.clone();
            let t = thread::spawn(move || s.cancel());
            let _ = scan.run(0,|_,_|false,|_,_,_,_| Ok(()),|_,_| {});
            t.join().unwrap();
            let end = scan.end.load(Acquire);
            assert!(matches!(end, DONE | CANCELLED));
            scan.cancel();
            assert_eq!(scan.end.load(Acquire),end);
        });
    }

    #[test]
    fn loom_two_takers() {
        check(|| {
            let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![0,0], |_| {}, (), 0..2,1,0));
            let seen = Arc::new(AtomicUsize::new(0));
            let run = |s: Arc<Cursor<(),i32,Toy>>, bits: Arc<AtomicUsize>, seat| {
                let _ = s.run(seat,|_,_|false, |_,r,_,_| {
                    assert_eq!(bits.fetch_or(1<<r.start,Relaxed) & (1<<r.start),0);
                    Ok(())
                }, |_,_| assert_eq!(bits.swap(7,Relaxed),3));
            };
            let (s,b) = (scan.clone(),seen.clone());
            let t = thread::spawn(move || run(s,b,1));
            run(scan.clone(),seen.clone(),0);
            t.join().unwrap();
            if scan.end.load(Acquire)==0 { run(scan.clone(),seen.clone(),0) }
            assert_eq!(seen.load(Acquire),7);
        });
    }

    #[test]
    fn loom_sleep_publish() {
        check(|| {
            let bell = Arc::new(AtomicUsize::new(0));
            let b = bell.clone();
            let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![()], move |_| { b.store(1,Relaxed); }, (),0..1,1,0));
            let parent = scan.pop().unwrap();
            let s = scan.clone();
            let t = thread::spawn(move || s.finish(&parent,1,|_,push| push((),0..1,1)));
            let poll = scan.run(0,|_,_|false,|_,_,_,_| Ok(()),|_,_| {});
            t.join().unwrap();
            assert!(poll.is_ready() || bell.load(Acquire)==1);
        });
    }
}

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn missing_rows_and_failed_take_are_terminal() {
    for fail in [false,true] {
        let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![();129], |_| {}, (),0..1,1,43));
        let mut workers:Vec<_> = (0..129).map(|_|scan.seat().unwrap()).collect();
        assert!(scan.seat().is_none());
        let _ = workers[128].run_one(|_,_,_,_| if fail { Err("bad page".into()) } else { Ok(()) },|_,_| {});
        for w in &mut workers {
            match w.run_one(|_,_,_,_| unreachable!(),|_,_| {}) {
                Poll::Ready(Err(Failure::Lost(r))) if !fail => assert_eq!(r,0..43),
                Poll::Ready(Err(Failure::Format(s))) if fail => assert_eq!(s,"bad page"),
                _ => panic!("lost terminal cause"),
            }
        }
    }
}

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn abandoned_delivery_refunds_the_bank() {
    let bank = crate::Bank::<Toy>::new(100,1,|_|unreachable!());
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _refund = bank.fund_handoff(100,false).unwrap();
        assert_eq!(bank.drawn(),100);
        panic!("failed handoff")
    }));
    assert_eq!(bank.drawn(),0);
}

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn deferred_turn_holds_end_and_bypasses_cpu_only_when_admitted() {
    let scan = Arc::new(Cursor::<_,_,Toy>::new(vec![()], |_| {}, 0,0..1,1,0));
    let mut seat = scan.seat().unwrap();
    let mut take = |allow,expected| seat.run_io(|_,at| at==allow,|&op,r,_,push,_,defer| {
        assert_eq!((op,r.start),expected);
        if op==0 {
            defer(1,7,10);
            defer(2,9,20);
            push(3,0..1,1);
        }
        Ok(())
    },|_,_|{});
    for (at,expected) in [(0,(0,0)),(20,(2,9)),(0,(3,0))] {
        assert!(matches!(take(at,expected),Poll::Ready(Ok(true))));
    }
    assert!(take(0,(0,0)).is_pending());
    assert!(matches!(take(10,(1,7)),Poll::Ready(Ok(true))));
    assert!(matches!(take(0,(0,0)),Poll::Ready(Ok(false))));
}

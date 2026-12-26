use super::*;

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn sleeping_seats_and_successors() {
    for workers in [1,2,8,32] {
        let threads: Arc<Vec<OnceLock<std::thread::Thread>>> =
            Arc::new((0..workers).map(|_| OnceLock::new()).collect());
        let wake = threads.clone();
        let scan = Cursor::new(vec![vec![]; workers], move |i| wake[i].get().unwrap().unpark(),
                               0, 0..8191, 1);
        std::thread::scope(|scope| {
            for seat in 0..workers {
                let scan = &scan;
                let thread = &threads[seat];
                scope.spawn(move || {
                    thread.set(std::thread::current()).unwrap();
                    let mut seed = seat+1;
                    loop {
                        match scan.run_one(seat, |op,r,s,_| {
                            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                            if seed % 3 == 0 { std::thread::yield_now() }
                            s.extend(r.map(|i| i+op*8191));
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
        let mut all: Vec<_> = scan.into_seats().flatten().collect();
        all.sort_unstable();
        assert_eq!(all, (0..8448).collect::<Vec<_>>());
    }
}

#[cfg(not(all(loom,feature="loom")))]
#[test]
fn panic_ends_before_last() {
    let scan = Cursor::new(vec![()], |_| {}, (), 0..1, 1);
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = scan.run_one(0, |_,_,_,_| panic!(), |_,_| unreachable!());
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
    fn loom_late_ends() {
        check(|| {
            let stretch = Arc::new(Stretch::new(5..12,1));
            let page = Arc::new(Slot::<()>::new(5..12));
            let (s,p) = (stretch.clone(),page.clone());
            let t = thread::spawn(move || {
                s.settle((), |_| assert!(p.cover(&s.rows)));
            });
            if stretch.installed(0) { assert!(page.cover(&stretch.rows)) }
            t.join().unwrap();
            assert_eq!(page.left.load(Acquire),0);
        });
    }

    #[test]
    fn loom_cancel_finish() {
        check(|| {
            let scan = Arc::new(Cursor::new(vec![()], |_| {}, (), 0..1,1));
            let s = scan.clone();
            let t = thread::spawn(move || s.cancel());
            let _ = scan.run_one(0,|_,_,_,_| {},|_,_| {});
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
            let scan = Arc::new(Cursor::new(vec![0,0], |_| {}, (), 0..2,1));
            let seen = Arc::new(AtomicUsize::new(0));
            let run = |s: Arc<Cursor<(),i32>>, bits: Arc<AtomicUsize>, seat| {
                let _ = s.run_one(seat, |_,r,_,_| {
                    assert_eq!(bits.fetch_or(1<<r.start,Relaxed) & (1<<r.start),0);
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
            let scan = Arc::new(Cursor::new(vec![()], move |_| { b.store(1,Relaxed); }, (),0..1,1));
            let parent = scan.pop(true).unwrap();
            let s = scan.clone();
            let t = thread::spawn(move || s.finish(&parent,1,|_,push| push((),0..1,1)));
            let poll = scan.run_one(0,|_,_,_,_| {},|_,_| {});
            t.join().unwrap();
            assert!(poll.is_ready() || bell.load(Acquire)==1);
        });
    }
}

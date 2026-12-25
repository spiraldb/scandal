use super::*;

fn empty(cell: Cell) -> Cell { cell.under(Selection::new([])) }

fn read(i: u32) -> Cell { Cell::new([Bytes(span(i))], |_| ready(1)) }

fn bytes(v: u32, r: std::ops::Range<u64>) -> Span { Span::new(v, r.start, r.end) }

pub(super) fn overlap(when: When, seed: u64) -> Log {
    let [(a, x), (b, y), (c, z)] = ranges(seed);
    let results = Arc::new(Mutex::new([vec![], vec![], vec![]]));
    let out = results.clone();
    let head = Plan::batch(1, Cell::new([Bytes(bytes(a, x))], move |args| {
        out.lock().unwrap()[0] = args.bytes[0].to_vec();
        ready(1)
    }));
    let out = results.clone();
    let tail = Plan::batch(2, Cell::new([Bytes(bytes(b, y)), Bytes(bytes(c, z))], move |args| {
        let mut out = out.lock().unwrap();
        out[1] = args.bytes[0].to_vec();
        out[2] = args.bytes[1].to_vec();
        ready(1)
    }));
    let tail = if matches!(when, When::Before) { tail } else { tail.after(read(9)) };
    let mut w = Run::new(Plan::pair(head, tail), Trace::default());
    w.drain();
    if matches!(when, When::After) { w.arrive(a); w.drain(); }
    if !matches!(when, When::Before) { w.arrive(9); w.drain(); }
    shuffle(&mut w.disk.air, seed);
    while let Some(r) = w.disk.air.first() {
        w.arrive(r.span().object);
        w.drain();
    }
    let mut log = w.log();
    log.slices = results.lock().unwrap().to_vec();
    log
}

fn weight(n: u64, bytes: usize) -> Cell {
    Cell::new([], move |_| Ok(Step::Ready(Arc::new(n), bytes)))
}

fn bank(memory: usize, slots: usize) -> Budget {
    Arc::new(Mutex::new(Bank::new(memory, slots)))
}

impl Trial {
    pub(super) fn events(self, seed: u64) -> Log {
        let (n, _) = shape(seed);
        let trace = Trace::default();
        let log = trace.clone();
        let mut w = match self {
            Failure(at) => {
                let plan = match at {
                    ErrorAt::Required => {
                        Plan::batch(1, Cell::new([Required(read(2)), Bytes(span(1))], |_| ready(1)))
                    }
                    ErrorAt::Optional => Plan::batch(1, Cell::new([Optional(read(2))], |args| {
                        assert!(args.values[0].is_none());
                        if args.bytes.is_empty() { Ok(Step::More(vec![span(1)])) } else { ready(1) }
                    })),
                    ErrorAt::BeyondLimit => Plan::pair(Plan::batch(1, read(1)), Plan::batch(2, read(2))),
                };
                let mut w = Run::budget(plan, trace, bank(4096, 2), matches!(at, ErrorAt::BeyondLimit).then_some(1));
                w.drain();
                let i = w.disk.air.iter().position(|r| r.span() == span(2)).unwrap();
                w.scan.land(w.disk.air.remove(i), Err(42), 0);
                w.drain();
                if matches!(at, ErrorAt::Required) {
                    assert_eq!(w.disk.air.len(), 1);
                    return w.log();
                }
                w
            }
            Last(prune) => {
                let landed = Arc::new(AtomicUsize::new(0));
                let count = landed.clone();
                let head = Cell::new([Bytes(span(1))], move |_| {
                    log.lock().unwrap().made_at.push(count.load(Relaxed));
                    ready(1)
                });
                let plan = Plan::batch(1, if prune { empty(head) } else { head })
                    .offering(Cell::new([Bytes(Span::new(2, 0, n))], |_| ready(2)));
                let mut w = Run::new(plan, trace);
                w.landed = landed;
                w.drain();
                assert_eq!(w.disk.air.len(), 2);
                w.trace.lock().unwrap().ended_before_landing = w.done;
                w.arrive(1);
                w.drain();
                return w.log();
            }
            Close(_) | Abandon => {
                let reject = Cell::new([Bytes(span(1))], move |_| {
                    log.lock().unwrap().closed.push(0);
                    ready(0)
                });
                let head = Plan::batch(1, empty(reject)).offering(read(2));
                let tail = if matches!(self, Abandon) {
                    let log = trace.clone();
                    let parser = Cell::new([Bytes(span(2))], move |_| ready(n));
                    Plan::batch(2, Cell::new([Required(parser)], move |args| collect(&log, args))).after(read(3))
                } else { Plan::batch(2, read(3)) };
                let mut w = Run::budget(Plan::pair(head, tail), trace, bank(1024, if matches!(self, Close(false)) { 1 } else { 3 }), None);
                w.drain();
                let before = w.disk.air.len();
                assert_eq!(before, if matches!(self, Close(false)) { 1 } else { 3 });
                w.arrive(1);
                w.drain();
                if !matches!(self, Close(false)) { w.arrive(2); w.drain(); }
                w.arrive(3);
                w.drain();
                let mut log = w.log();
                log.issued_before_close = before;
                log.closed.extend(log.rows.iter().map(|r| r.0));
                return log;
            }
            Retry(on) => {
                let budget = bank(0, 1);
                let peer = Arc::new(OnceLock::<Weak<Scan>>::new());
                let other = peer.clone();
                let gate = Cell::new([], move |_| {
                    let scan = other.get().unwrap().upgrade().unwrap();
                    let mut disk = Disk::default();
                    while scan.turn(&mut Worker::new(1), 0, &mut disk) == Turned::Did {}
                    log.lock().unwrap().refused = scan.refused() > 0 && disk.issued.is_empty();
                    ready(0)
                });
                let plan = match on {
                    RetryOn::Memory => Plan::batch(1, read(1)),
                    RetryOn::Head => Plan::pair(Plan::batch(1, empty(gate)), Plan::batch(2, read(1))),
                    RetryOn::NewAsker => Plan::pair(Plan::batch(1, read(1)).after(gate), Plan::batch(2, empty(read(1)))),
                };
                let mut w = Run::budget(plan, trace, budget.clone(), None);
                peer.set(Arc::downgrade(&w.scan)).unwrap();
                w.drain();
                if matches!(on, RetryOn::Memory) {
                    w.trace.lock().unwrap().refused = w.scan.refused() > 0;
                    budget.lock().unwrap().set_memory(8, &mut vec![]);
                } else {
                    assert_eq!(w.scan.turn_on_debt(&mut Worker::new(1), 0, &mut w.disk), Turned::Did);
                }
                w
            }
            Leave(running) => {
                let budget = bank(8, 1);
                let peer = Arc::new(OnceLock::<Weak<Scan>>::new());
                let other = peer.clone();
                let mem = budget.clone();
                let consumer = Cell::new([Required(weight(n, 8))], move |args| {
                    let sample = || {
                        let drawn = mem.lock().unwrap().drawn();
                        log.lock().unwrap().memory.push(drawn);
                    };
                    sample();
                    if running {
                        let scan = other.get().unwrap().upgrade().unwrap();
                        while scan.turn(&mut Worker::new(1), 0, &mut Disk::default()) == Turned::Did {}
                        sample();
                        assert_eq!(scan.turn(&mut Worker::new(1), 0, &mut Disk::default()), Turned::Done);
                    }
                    assert_eq!(args.values[0].unwrap().downcast_ref::<u64>(), Some(&n));
                    ready(1)
                });
                let plan = if running {
                    Plan::pair(Plan::batch(1, Cell::new([Required(weight(1, 0)), Required(weight(2, 0))], |_| ready(1)))
                        .after(weight(1, 0)), Plan::batch(2, consumer))
                } else {
                    Plan::pair(Plan::batch(1, consumer), Plan::batch(2, empty(read(2))))
                };
                let mut w = Run::budget(plan, trace, budget.clone(), running.then_some(1));
                peer.set(Arc::downgrade(&w.scan)).unwrap();
                w.drain();
                if !running {
                    // The second region has already taken its eight-byte flight.
                    w.trace.lock().unwrap().memory.push(budget.lock().unwrap().drawn() - w.disk.air.iter().map(|r| r.span().len() as usize).sum::<usize>());
                    w.arrive(2);
                    w.drain();
                }
                w.trace.lock().unwrap().memory.push(budget.lock().unwrap().drawn());
                return w.log();
            }
            Pressure => {
                let budget = bank(12, 1);
                let mem = budget.clone();
                let head = Cell::new([Required(weight(0, 4))], move |_| {
                    let drawn = mem.lock().unwrap().drawn();
                    log.lock().unwrap().memory.push(drawn);
                    ready(0)
                });
                let log = trace.clone();
                let tail = Cell::new([Required(weight(n, 8)), Bytes(Span::new(1, 0, 4))], move |args| collect(&log, args));
                let mut w = Run::budget(Plan::pair(Plan::batch(1, empty(head)), Plan::batch(2, tail)), trace, budget.clone(), None);
                w.drain();
                let flying = w.disk.air.iter().map(|r| r.span().len() as usize).sum::<usize>();
                w.trace.lock().unwrap().memory.push(budget.lock().unwrap().drawn() - flying);
                if flying > 0 { w.arrive(1); w.drain(); }
                w.trace.lock().unwrap().memory.push(budget.lock().unwrap().drawn());
                return w.log();
            }
            _ => unreachable!(),
        };
        w.drain();
        while let Some(read) = w.disk.air.first() {
            w.arrive(read.span().object);
            w.drain();
        }
        w.log()
    }
}

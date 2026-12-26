use super::*;

fn recipe(trace: &Trace, n: u64) -> Cell {
    let log = trace.clone();
    Cell::new([], move |_| {
        log.lock().unwrap().made_at.push(0);
        ready(n)
    })
}

fn consumer(trace: &Trace, cell: Cell) -> Cell {
    let log = trace.clone();
    Cell::new([Required(cell)], move |args| collect(&log, args))
}

impl Trial {
    pub(in super::super) fn all_orders(self, seed: u64) {
        let (_, turns) = self.values(seed, None);
        for order in 0..(1 << turns) {
            let (log, _) = self.values(seed, Some(order));
            assert_eq!(self.check(seed, &log), Ok(()), "{self:?} {order} {log:?}");
        }
    }

    pub(super) fn values(self, seed: u64, order: Option<usize>) -> (Log, usize) {
        let (n, cut) = shape(seed);
        let trace = Trace::default();
        let a = if matches!(self, Page(When::During)) {
            let log = trace.clone();
            Cell::new([Bytes(span(1))], move |_| {
                log.lock().unwrap().made_at.push(1);
                ready(n)
            })
        } else { recipe(&trace, n) };
        let log = trace.clone();
        let plan = match self {
            Collision | Repeat(false) => {
                let b = if matches!(self, Collision) { recipe(&trace, n + 1) } else { a.clone() };
                Plan::batch(1, Cell::new([Required(a), Required(b)], move |args| collect(&log, args)))
            }
            Repeat(true) => Plan::batch(1, consumer(&trace, a.clone()))
                .after(consumer(&trace, a.clone())).holding(a),
            Shrink(cause) => {
                let small = mask(cause, n, cut);
                let under = Selection::new((0..n).filter(|i| small & (1 << i) != 0).map(|i| i..i+1));
                let decode = Cell::new([], |args| {
                    let bits = args.selection.runs().iter().cloned().flatten().fold(0, |b,i| b | (1 << i));
                    ready(bits)
                });
                let inputs = [Required(decode.clone()), Required(decode.under(under.clone()))];
                Plan::batch(n, Cell::new(inputs, move |args| collect(&log, args)).under(under))
            }
            Page(when) => {
                let pair = Plan::pair(Plan::batch(cut, consumer(&trace, a.clone())),
                    Plan::batch(n, consumer(&trace, a.clone())));
                match when {
                    When::Before => pair.holding(a),
                    When::During => pair.after(Cell::new([Bytes(span(2))], |_| ready(1))).offering(a.clone()).holding(a),
                    When::After => pair.after(Cell::new([Required(a.clone())], |_| ready(1))).holding(a),
                }
            }
            _ => unreachable!(),
        };
        let mut run = Run::new(plan, trace);
        if matches!(self, Shrink(Cause::Bound)) {
            run.scan.tighten(Selection::new([0..cut]));
        }
        let mut rng = Rng(seed);
        let mut turns = 0;
        loop {
            if run.turn(order.map_or_else(|| rng.pick(2), |bits| (bits >> turns) & 1)) {
                turns += 1;
                assert!(turns < 32);
            } else if !run.disk.air.is_empty() {
                assert!(!run.done && run.trace.lock().unwrap().made_at.is_empty());
                if run.disk.air.iter().any(|r| r.span() == span(2)) {
                    assert!(run.disk.air.iter().any(|r| r.span() == span(1)));
                    run.arrive(2);
                } else {
                    run.arrive(1);
                }
            } else { break; }
        }
        (run.log(), turns)
    }
}

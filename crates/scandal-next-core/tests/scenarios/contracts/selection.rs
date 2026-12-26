//! Two rows per output page for Projection. Positions uses multi-row pages
//! with one byte per row, so even coalescing across a hole is observable.
use super::{*, script::*};
use scandal_next_core::seam::{Step, Value};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Event { Evidence, Filter(u64), Issue(u64) }

// Evidence resolves the prefix. Exact filtering resolves the rest in two
// independently released packets. Both paths accept and reject rows.
fn decisions(seed: u64) -> [(Event, u64, u64); 3] {
    let (n, cut) = shape(seed);
    let prefix = (1 << (cut + 1)) - 1;
    let tail = ((1 << ((n + 8) & !1)) - 1) ^ prefix;
    let even = 0x5555_5555_5555_5555;
    let mut packets = [tail & even, tail & !even];
    shuffle(&mut packets, seed);
    let keep = 0x9999_9999_9999_9999;
    [
        (Event::Evidence, prefix, prefix & even & !3),
        (Event::Filter(packets[0]), packets[0], packets[0] & keep),
        (Event::Filter(packets[1]), packets[1], packets[1] & keep),
    ]
}

fn positions(seed: u64) -> (u64, Rows) {
    let mut rng = Rng(seed);
    let w = 5 + rng.pick(12) as u64;
    let sparse = (3*w..4*w).filter(|_| rng.pick(3) == 0);
    let rows = [1, 2, 3, 2*w, 2*w+2, 2*w+3].into_iter().chain(sparse).chain([4*w+1]);
    (w, Rows::from_rows(rows.filter(|_| seed % 7 != 6)))
}

fn value(row: u64) -> u64 { 17 * row + 5 }

impl Script {
    pub(super) fn selection(&self, f: &mut Facts) -> u64 {
        let node = root();
        if matches!(self.trial, Trial::Projection) {
            let mut slots: Vec<_> = (0..32).map(|page| slot(Work::Decode(node.child(page as u32).declare()),
                page*2..page*2+2, &[], vec![(1, page..page+1)], |_| ready(1))).collect();
            let mut rounds = vec![];
            let (mut known, mut passed, mut issued) = (0, 0, 0u64);
            for (event, decided, keep) in decisions(self.seed) {
                let trace = self.trace.clone();
                slots.push(slot(Work::Cell(node.declare()), 0..64, &[], vec![], move |_| {
                    trace.lock().unwrap().projection.push(event);
                    ready(keep)
                }));
                known |= decided;
                passed |= keep;
                let mut wave = vec![];
                for page in 0..32 {
                    let pair = 3u64 << (2 * page);
                    if known & pair == pair && passed & pair != 0 && issued & pair == 0 {
                        wave.push((0, page, Rows::bits(passed & pair)));
                        issued |= pair;
                    }
                }
                rounds.push(wave);
            }
            let inputs: Vec<_> = rounds.iter().flatten().map(|&(_, i, _)| (0, i)).collect();
            slots.push(slot(Work::Emit, 0..64, &inputs, vec![], |_| ready(1)));
            f.enter(0, &node, 0..64, slots);
            for (i, mut wave) in rounds.into_iter().enumerate() {
                let at = 32 + i as u32;
                if i == 0 { f.ask(0, at..at+1); }
                f.wait((0, at));
                wave.push((0, at+1, Rows::all(0..1)));
                f.say(Ask::Slots(wave));
            }
            f.wait((0, 35));
            f.say(Ask::Close(Rows::bits(passed), Some((0, 35))));
            return 64;
        }
        let (width, wanted) = positions(self.seed);
        let (n, split) = (width * 5, 2 * width + 1);
        let pages = (0..5).map(|page| {
            let rows = page*width..(page+1)*width;
            let trace = self.trace.clone();
            slot(Work::Decode(node.child(page as u32).declare()), rows.clone(), &[], vec![(1, rows)], move |args| {
                trace.lock().unwrap().decoded.push(page);
                Ok(Step::Ready(Value::new(args.rows.map(value).collect::<Vec<_>>()), 0))
            })
        }).collect();
        f.enter(0, &node, 0..n, pages);
        let half = |i, rows: std::ops::Range<u64>| {
            let mut part = Facts::new();
            let selected = Rows::from_rows(wanted.clip(&rows).iter().filter(|&r| r != 2 && r != 2*width+2));
            if selected.count() == 0 { part.say(Ask::Close(selected, None)); return part; }
            let pages: Vec<_> = (0..5).filter(|&p| selected.meets(&(p*width..(p+1)*width))).collect();
            let inputs: Vec<_> = pages.iter().map(|&p| (0, p as u32)).collect();
            let mut asks: Vec<_> = pages.iter().map(|&p| (0, p as u32, wanted.clip(&(p*width..(p+1)*width)))).collect();
            let emit = slot(Work::Emit, rows.clone(), &inputs, vec![], move |args| {
                let values: Vec<_> = args.under.iter().map(|r| {
                    let pos = pages.iter().position(|&p| p == r/width).unwrap();
                    args.values[pos].unwrap().downcast_ref::<Vec<u64>>().unwrap()[(r%width) as usize]
                }).collect();
                Ok(Step::Ready(Value::new(values), 0))
            });
            part.enter(i, &node.child(5+i as u32), rows, vec![emit]);
            asks.push((i, 0, selected.clone()));
            part.say(Ask::Slots(asks));
            part.wait((i, 0));
            part.say(Ask::Close(selected, Some((i, 0))));
            part
        };
        f.cut(split, half(1, 0..split), half(2, split..n));
        n
    }
}

pub(super) fn check(t: Trial, seed: u64, log: &Log) -> Check {
    require(log.end == Some(Ok(())), "scan did not finish")?;
    if t == Projection {
        let mut steps = decisions(seed).into_iter();
        let (mut known, mut eligible, mut issued) = (0, 0, 0);
        for &event in &log.projection {
            if let Event::Issue(page) = event {
                require(page < 32, "invalid projection page")?;
                let pair = 3u64 << (2 * page);
                require(known & pair == pair && eligible & pair != 0, "output before decision or for rejected row")?;
                issued |= pair;
            } else {
                let (expected, decided, accepted) = steps.next().ok_or("unexpected decision")?;
                require(event == expected, "wrong decision order")?;
                known |= decided;
                eligible |= accepted;
            }
        }
        let mut rows = log.rows.clone();
        rows.sort_unstable();
        return require(steps.next().is_none() && eligible & !issued == 0 &&
            Rows::bits(eligible).iter().map(|r| (r, 1)).eq(rows), "missing projection");
    }
    let (w, wanted) = positions(seed);
    let requested = |p| wanted.meets(&(p*w..(p+1)*w));
    for (object, bytes) in &log.reads {
        require(*object == 1 && !bytes.is_empty() && bytes.end <= 5*w &&
            bytes.clone().all(|b| requested(b/w)), "read page outside requested rows")?;
    }
    require(log.decoded.iter().copied().all(requested), "decoded page outside requested rows")?;
    let mut expected = wanted.iter().filter(|&r| r != 2 && r != 2*w+2);
    for (rows, values) in &log.batches {
        require(!rows.is_empty() && rows.len() == values.len(), "missing batch positions")?;
        for (&r, &actual) in rows.iter().zip(values) {
            require(expected.next() == Some(r) && actual == value(r), "wrong root position or value")?;
            require(log.decoded.contains(&(r/w)) && log.reads.iter().any(|(_, b)| b.contains(&r)), "missing page")?;
        }
    }
    require(expected.next().is_none(), "lost requested rows")
}

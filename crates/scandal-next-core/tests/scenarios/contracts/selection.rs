//! Two rows per output page for Projection. Positions uses multi-row pages
//! with one byte per row, so even coalescing across a hole is observable.
use super::{Ask, Facts, Rows, Script, Selection, script::*};
use scandal_next_core::seam::{Step, Value, Work};
use super::{Check, Log, Rng, Trial, shape, shuffle};

#[derive(Debug, Clone, Copy)]
pub(super) enum Event {
    Evidence,
    Filter(u64),
    Issue(u64), // physical output page at submission
}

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

struct File {
    width: u64,
    split: u64,
    wanted: Vec<u64>,
    deleted: u64,
    rejected: u64,
}

impl File {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let width = 5 + rng.pick(12) as u64;
        let mut wanted = vec![1, 2, 3, 2 * width, 2 * width + 2, 2 * width + 3, 4 * width + 1];
        for row in 3 * width..4 * width {
            if rng.pick(3) == 0 {
                wanted.push(row);
            }
        }
        wanted.sort_unstable();
        if seed % 7 == 6 {
            wanted.clear();
        }
        Self { width, split: 2 * width + 1, wanted, deleted: 2, rejected: 2 * width + 2 }
    }

    fn survives(&self, row: u64) -> bool {
        row != self.deleted && row != self.rejected
    }
}

fn value(row: u64) -> u64 {
    17 * row + 5
}

impl Script {
    pub(super) fn selection(&self, f: &mut Facts) -> u64 {
        let node = root();
        if matches!(self.trial, Trial::Projection) {
            let mut slots: Vec<_> = (0..32).map(|page| slot(Work::Decode(node.child(page as u32).declare()),
                page*2..page*2+2, &[], vec![span(1, page..page+1)], |_| ready(1))).collect();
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
        let file = File::new(self.seed);
        let wanted = Rows::from_rows(file.wanted.iter().copied());
        let n = file.width * 5;
        let pages = (0..5).map(|page| {
            let rows = page*file.width..(page+1)*file.width;
            let trace = self.trace.clone();
            slot(Work::Decode(node.child(page as u32).declare()), rows.clone(), &[], vec![span(1, rows)], move |args| {
                trace.lock().unwrap().decoded.push(page);
                Ok(Step::Ready(Value::new(args.rows.map(value).collect::<Vec<_>>()), 0))
            })
        }).collect();
        f.enter(0, &node, 0..n, pages);
        let half = |i, rows: std::ops::Range<u64>| {
            let mut part = Facts::new();
            let selected = Rows::from_rows(wanted.clip(&rows).iter().filter(|&r| file.survives(r)));
            if selected.count() == 0 { part.say(Ask::Close(selected, None)); return part; }
            let width = file.width;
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
        f.cut(file.split, half(1, 0..file.split), half(2, file.split..n));
        n
    }
}

pub(super) fn check(t: Trial, seed: u64, log: &Log) -> Check {
    if log.end != Some(Ok(())) {
        return Err("scan did not finish");
    }
    if matches!(t, Trial::Projection) {
        let mut steps = decisions(seed).into_iter();
        let (mut known, mut eligible, mut issued) = (0u64, 0u64, 0u64);
        for event in &log.projection {
            match event {
                Event::Issue(page) => {
                    if *page >= 32 {
                        return Err("invalid projection page");
                    }
                    let pair = 3u64 << (2 * page);
                    if known & pair != pair || eligible & pair == 0 {
                        return Err("output issued before decision or for rejected row");
                    }
                    issued |= pair;
                }
                _ => {
                    let Some((expected, decided, accepted)) = steps.next() else {
                        return Err("unexpected decision");
                    };
                    match (event, expected) {
                        (Event::Evidence, Event::Evidence) => {}
                        (Event::Filter(a), Event::Filter(b)) if *a == b => {}
                        _ => return Err("wrong decision order"),
                    }
                    known |= decided;
                    eligible |= accepted;
                }
            }
        }
        let mut rows = log.rows.clone();
        rows.sort_unstable();
        let expected: Vec<_> = (0..64).filter(|i| eligible & (1 << i) != 0).map(|i| (i, 1)).collect();
        if steps.next().is_some() || eligible & !issued != 0 || rows != expected {
            return Err("missing projection");
        }
    } else {
        let file = File::new(seed);
        let wanted = |page| file.wanted.iter().any(|r| r / file.width == page);
        for (object, bytes) in &log.reads {
            if *object != 1 || bytes.is_empty() || bytes.end > 5 * file.width
                || bytes.clone().any(|b| !wanted(b / file.width)) {
                return Err("read page outside requested rows");
            }
        }
        if log.decoded.iter().any(|&page| !wanted(page)) {
            return Err("decoded page outside requested rows");
        }
        let mut expected = file.wanted.iter().copied().filter(|&r| file.survives(r));
        for (rows, values) in &log.batches {
            if rows.is_empty() || rows.len() != values.len() {
                return Err("missing batch positions");
            }
            for (&row, &actual) in rows.iter().zip(values) {
                if expected.next() != Some(row) || actual != value(row) {
                    return Err("wrong root position or value");
                }
                if !log.decoded.contains(&(row / file.width))
                    || !log.reads.iter().any(|(_, bytes)| bytes.contains(&row)) {
                    return Err("missing page");
                }
            }
        }
        if expected.next().is_some() {
            return Err("lost requested rows");
        }
    }
    Ok(())
}

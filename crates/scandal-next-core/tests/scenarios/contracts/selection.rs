//! Two rows per output page for Projection. Positions uses multi-row pages
//! with one byte per row, so even coalescing across a hole is observable.
use super::{Check, Log, Plant, Rng, Trial, shape, shuffle};

#[derive(Debug)]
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

pub(super) struct File {
    pub width: u64,
    pub split: u64,
    pub wanted: Vec<u64>,
    pub deleted: u64,
    pub rejected: u64,
}

impl File {
    pub(super) fn new(seed: u64) -> Self {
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

pub(super) fn run(t: Trial, seed: u64, plant: Plant) -> Log {
    let broken = plant == Plant::Primary;
    let mut log = Log::default();
    if matches!(t, Trial::Projection) {
        let (mut known, mut passed, mut issued) = (0, 0, 0u64);
        for (event, decided, keep) in decisions(seed) {
            log.projection.push(event);
            known |= decided;
            passed |= keep;
            for page in 0..32 {
                let pair = 3u64 << (2 * page);
                if passed & pair == 0 || issued & pair != 0 {
                    continue;
                }
                if broken || known & pair == pair {
                    log.projection.push(Event::Issue(page));
                    issued |= pair;
                }
            }
        }
        for row in 0..64 {
            if passed & issued & (1 << row) != 0 {
                log.rows.push((row, 1));
            }
        }
    } else {
        let file = File::new(seed);
        let mut fetched = vec![];
        for page in 0..5 {
            let bytes = page * file.width..(page + 1) * file.width;
            if broken || file.wanted.iter().any(|row| bytes.contains(row)) {
                log.reads.push((1, bytes.clone()));
                log.decoded.push(page);
                fetched.extend(bytes);
            } else if plant == Plant::DecodeGap {
                log.decoded.push(page);
            }
        }
        for half in [0..file.split, file.split..5 * file.width] {
            let mut rows: Vec<_> = fetched.iter().copied().filter(|&row|
                half.contains(&row) && file.wanted.contains(&row) && file.survives(row)
            ).collect();
            if rows.is_empty() {
                continue;
            }
            let values = rows.iter().copied().map(value).collect();
            if plant == Plant::LocalRows {
                for row in &mut rows {
                    *row -= half.start;
                }
            }
            log.batches.push((rows, values));
        }
    }
    log.end = Some(Ok(()));
    log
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

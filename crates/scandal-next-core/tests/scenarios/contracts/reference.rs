//! Serial reference. Track every byte separately and execute ready recipes immediately.
use std::collections::BTreeMap;

use super::{ErrorAt, Log, RetryOn, Trial, When, byte, mask, ranges, shape, shuffle};
use Trial::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plant {
    Clean,
    Primary,
    AliasRevision,
    BadSlice,
    EarlyEnd,
    LostWake,
    WrongKey,
    DoubleClose,
    Leak,
    FatalAdvice,
    IgnoreAsker,
    StaleDeletes,
    LostHandle,
    LateError,
    EarlyJoin,
    DecodeGap,
    LocalRows,
    PrivateTable,
    BadRebuild,
}

impl Trial {
    pub(super) fn reference(self, seed: u64, plant: Plant) -> Log {
        let broken = plant == Plant::Primary;
        let mut log = Log::default();
        let (n, cut) = shape(seed);
        let mut cache = BTreeMap::new();
        let mut make = |key, recipe, time| {
            let result = cache.entry(key).or_insert_with(|| {
                log.made_at.push(time);
                recipe
            });
            *result
        };
        match self {
            Projection | Positions => return super::selection::run(self, seed, plant),
            RoundTrip | Rate(_) => return super::policy::run(self, seed, broken),
            Expression(_) | Remake(_) => return super::values::run(self, seed, plant),
            FailedCharge => {
                // A single required read fails. No sibling, outstanding I/O or exported buffer.
                log.reads.push((2, 0..8));
                let mut charged = 8;
                log.memory.push(charged);
                if !broken && plant != Plant::Leak {
                    charged -= 8;
                }
                log.memory.push(charged);
                log.end = Some(Err(42));
                return log;
            }
            Collision => {
                for recipe in [n, n + 1] {
                    let published = if plant == Plant::WrongKey { 2 * n + 1 - recipe } else { recipe };
                    make(published, recipe, 0);
                }
                for key in [n, n + 1] {
                    log.given.push(cache[&if broken { n } else { key }]);
                }
                log.rows.push((0, 1));
            }
            Repeat(late) => {
                for i in [0, 1] {
                    log.given.push(make(if broken { i } else { 0 }, n, if late { i as usize } else { 0 }));
                }
                log.rows.push((0, 1));
            }
            Overlap(when) => {
                log.overlap(seed, when, plant);
                log.rows.extend([(0, 1), (1, 1)]);
            }
            Shrink(cause) => {
                let full = (1 << n) - 1;
                let mut selected = full;
                for step in 0..2 {
                    if step == 1 && !(plant == Plant::StaleDeletes && matches!(cause, super::Cause::Deletes)) {
                        selected &= mask(cause, n, cut);
                    }
                    log.given.push(make(if broken { 0 } else { selected }, selected, step));
                }
                log.rows.push((0, u64::from(selected.count_ones())));
            }
            Page(when) => {
                // Publish the opening before completion. A cut during opening joins it.
                let mut waiting = vec![];
                if !matches!(when, When::Before) {
                    waiting.push(0);
                }
                if matches!(when, When::After) {
                    for key in waiting.drain(..) {
                        make(key, n, 0);
                    }
                }
                for at in [0, cut] {
                    let lost = plant == Plant::LostHandle && matches!(when, When::After);
                    waiting.push(if broken || lost { at } else { 0 });
                }
                for key in waiting {
                    make(key, n, 1);
                }
                for (at, end) in [(0, cut), (cut, n)] {
                    log.given.push(make(if broken { at } else { 0 }, n, 2));
                    log.rows.push((at, end - at));
                }
            }
            Failure(at) => {
                log.reads.push((2, 0..8));
                if !matches!(at, ErrorAt::Optional) {
                    log.reads.push((1, 0..8));
                }
                // Revision 2 fails first. Revision 1 never lands in the required case.
                match at {
                    ErrorAt::Required => {
                        if !broken {
                            log.end = Some(Err(42));
                        }
                        return log;
                    }
                    ErrorAt::Optional | ErrorAt::BeyondLimit if broken
                        || (plant == Plant::FatalAdvice && matches!(at, ErrorAt::Optional))
                        || (plant == Plant::LateError && matches!(at, ErrorAt::BeyondLimit)) => {
                        log.end = Some(Err(42));
                        return log;
                    }
                    ErrorAt::Optional => {
                        log.reads.push((1, 0..8)); // exact filter after evidence failed
                        log.rows.push((0, 1));
                    }
                    ErrorAt::BeyondLimit => {
                        // Deliver by position. The second row's failure is pending.
                        for item in [Ok(0), Err(42)] {
                            if !log.rows.is_empty() {
                                break;
                            }
                            match item {
                                Ok(at) => log.rows.push((at, 1)),
                                Err(code) => {
                                    log.end = Some(Err(code));
                                    return log;
                                }
                            }
                        }
                    }
                }
            }
            Retry(on) => {
                let mut available = 0;
                let mut first = 0;
                let mut askers = vec![1];
                let mut waiting = true;
                if available < 8 {
                    log.refused = true;
                    waiting = !broken;
                }
                match on {
                    RetryOn::Memory => available += 8,
                    RetryOn::NewAsker if plant == Plant::IgnoreAsker => {}
                    RetryOn::NewAsker => askers.push(0),
                    RetryOn::Head => first = 1,
                }
                if waiting && (available >= 8 || askers.contains(&first)) {
                    log.reads.push((1, 0..8));
                    log.rows.push((u64::from(matches!(on, RetryOn::Head)), 1));
                } else {
                    return log;
                }
            }
            Last(empty) => {
                log.reads.push((1, 0..8));
                if plant == Plant::EarlyEnd {
                    log.ended_before_landing = true;
                    log.end = Some(Ok(()));
                    return log;
                }
                // With no queued work a broken poller ignores the sole landing.
                if broken {
                    return log;
                }
                log.made_at.push(1);
                if !empty {
                    log.rows.push((0, 1));
                }
            }
            Close(early) => {
                let mut pending = vec![2, 3];
                if early {
                    log.reads.push((pending.remove(0), 0..8));
                }
                log.issued_before_close = log.reads.len();
                log.closed.push(0);
                if !broken {
                    pending.retain(|id| !log.closed.contains(&(u64::from(*id) - 2)));
                }
                for id in pending.drain(..) {
                    log.reads.push((id, 0..8));
                    log.closed.push(u64::from(id - 2));
                }
                if early && (broken || plant == Plant::DoubleClose) {
                    log.closed.push(0);
                }
                log.rows.push((1, 1));
            }
            Abandon => {
                log.reads.push((2, 0..8));
                let mut bytes = None;
                // No consumers at landing. The file remains open for the next parser.
                if !broken {
                    bytes = Some(n);
                }
                log.given.push(bytes.unwrap_or_else(|| {
                    log.reads.push((2, 0..8));
                    n
                }));
                log.rows.push((1, 1));
            }
            Leave(_) | Pressure => {
                // Each allocation records its size and whether a consumer will keep it.
                let mut values = vec![(n, 8, !matches!(self, Leave(false)))];
                if matches!(self, Pressure) {
                    values.push((n + 1, 4, false));
                } else {
                    log.rows.push((0, 1));
                }
                let bytes = |values: &[(u64, usize, bool)]| values.iter().map(|v| v.1).sum();
                log.memory.push(bytes(&values));
                // At the limit, scope exit or memory pressure, release unused allocations.
                values.retain(|&(_, _, pinned)| pinned != broken);
                log.memory.push(bytes(&values));
                if matches!(self, Pressure) && bytes(&values) + 4 <= 12 {
                    log.reads.push((1, 0..4));
                    log.given.extend(values.iter().map(|v| v.0));
                    log.rows.push((1, 1));
                }
                values.clear();
                log.memory.push(bytes(&values));
            }
            Divide(workers) => {
                let mut start = 0;
                for end in [cut << 18, n << 18] {
                    if end != n << 18 && ((workers > 1) == broken) {
                        continue;
                    }
                    log.parts.push((start, end - start));
                    log.rows.push((start, end - start));
                    start = end;
                }
            }
            Join(_) | JoinTiming(_) | Dictionary(_) => {
                let order = self.order(seed);
                let mut missing = order.len();
                for (i, column) in order.into_iter().enumerate() {
                    missing -= 1;
                    let ready = if broken { missing == 0 } else { column == 0 };
                    if matches!(self, Dictionary(_)) && ready {
                        log.made_at.push(i + 1);
                    }
                    if matches!(self, JoinTiming(_)) && missing == usize::from(broken || plant == Plant::EarlyJoin) {
                        log.made_at.push(i + 1);
                        log.rows.push((0, 1));
                    }
                    if broken || (missing == 0 && plant != Plant::LostWake) {
                        log.wakes += 1;
                    }
                }
                if missing == 0 && !matches!(self, JoinTiming(_)) {
                    log.rows.push((0, 1));
                }
            }
        }
        log.end = Some(Ok(()));
        log
    }
}

impl Log {
    fn overlap(&mut self, seed: u64, when: When, plant: Plant) {
        let asks = ranges(seed);
        let mut store = BTreeMap::new();
        let mut flights = vec![];
        let land = |flights: &mut Vec<(u32, u64)>, store: &mut BTreeMap<_, _>| {
            shuffle(flights, seed);
            for (v, i) in flights.drain(..) {
                store.insert((v, i), byte(v, i));
            }
        };
        for (j, (v, r)) in asks.iter().enumerate() {
            if j == 1 && matches!(when, When::After) {
                land(&mut flights, &mut store);
            }
            for i in r.clone() {
                if plant != Plant::Primary && (store.contains_key(&(*v, i)) || flights.contains(&(*v, i))) {
                    continue;
                }
                flights.push((*v, i));
                self.reads.push((*v, i..i + 1));
            }
        }
        land(&mut flights, &mut store);
        for (v, r) in asks {
            let v = if plant == Plant::AliasRevision { 1 } else { v };
            let r = if plant == Plant::BadSlice { 0..r.end - r.start } else { r };
            self.slices.push(r.map(|i| store[&(v, i)]).collect());
        }
    }
}

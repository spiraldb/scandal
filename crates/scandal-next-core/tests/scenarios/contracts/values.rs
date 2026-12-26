//! An expensive expression over fixed-width values, with constant-code
//! batches so the result can be recorded as one run per batch.
use std::ops::Range;

use super::{Check, Log, Plant, Rng, Trial, shape, shuffle};

const PACKET: usize = 1 << 16;

#[derive(Debug, PartialEq)]
pub(super) enum Call {
    Entries(Range<usize>),
    Batch(usize),
}

struct Requests {
    entries: usize,
    batches: Vec<(usize, usize)>, // code, count
    order: Vec<usize>,
}

impl Requests {
    fn new(seed: u64, delta: i32) -> Self {
        let mut rng = Rng(seed);
        let entries = PACKET + 1 + rng.pick(PACKET);
        let rows = entries.checked_add_signed(delta as isize).unwrap();
        let codes = [entries - 1, 0, PACKET - 1, entries - 1, PACKET];
        let mut order: Vec<_> = (0..codes.len()).collect();
        shuffle(&mut order, seed);
        let batches = codes.into_iter().enumerate().map(|(i, code)| {
            (code, (i + 1) * rows / codes.len() - i * rows / codes.len())
        }).collect();
        Self { entries, batches, order }
    }
}

fn expression(entry: usize) -> u64 {
    3 * entry as u64 + 7
}

pub(super) fn run(t: Trial, seed: u64, plant: Plant) -> Log {
    let broken = plant == Plant::Primary;
    let mut log = Log::default();
    match t {
        Trial::Expression(delta) => {
            let requests = Requests::new(seed, delta);
            let mut left: usize = requests.batches.iter().map(|b| b.1).sum();
            let mut tables = [vec![], vec![]];
            for wave in requests.order.chunks(2) {
                // Both workers see the offer before either consumes a batch.
                let build = (left >= requests.entries) != broken;
                for (worker, &batch) in wave.iter().enumerate() {
                    let table = &mut tables[if plant == Plant::PrivateTable { worker } else { 0 }];
                    let (code, count) = requests.batches[batch];
                    if table.is_empty() && build {
                        for start in (0..requests.entries).step_by(PACKET) {
                            let range = start..(start + PACKET).min(requests.entries);
                            log.evaluations.push(Call::Entries(range.clone()));
                            table.extend(range.map(expression));
                        }
                    }
                    let value = if table.is_empty() {
                        log.evaluations.push(Call::Batch(batch));
                        expression(code)
                    } else {
                        table[code]
                    };
                    log.given.push(value);
                    log.rows.push((batch as u64, count as u64));
                    left -= count;
                }
            }
        }
        Trial::Remake(scope) => {
            // Two independent pieces. Ask for both again after releasing
            // the whole scope, or just the first piece under pressure.
            let (n, cut) = shape(seed);
            let mut cache = [None; 2];
            for pass in 0..2 {
                for (key, input) in [n, cut].into_iter().enumerate() {
                    let result = cache[key].get_or_insert_with(|| {
                        log.rebuilt.push((pass, key));
                        input * 3 + 7 + u64::from(pass == 1 && plant == Plant::BadRebuild)
                    });
                    log.given.push(*result);
                }
                log.rows.push((pass, 1));
                if pass == 0 && !broken {
                    cache[0] = None;
                    if scope {
                        cache[1] = None;
                    }
                }
                log.memory.push(cache.iter().flatten().count() * 8);
            }
        }
        _ => unreachable!(),
    }
    log.end = Some(Ok(()));
    log
}

pub(super) fn check(t: Trial, seed: u64, log: &Log) -> Check {
    if log.end != Some(Ok(())) {
        return Err("scan stranded");
    }
    match t {
        Trial::Expression(delta) => {
            let requests = Requests::new(seed, delta);
            let mut calls = log.evaluations.iter().collect::<Vec<_>>();
            calls.sort_by_key(|call| match call {
                Call::Entries(range) => range.start,
                Call::Batch(batch) => *batch,
            });
            if delta < 0 {
                if calls.len() != requests.batches.len()
                    || calls.iter().enumerate().any(|(i, c)| **c != Call::Batch(i)) {
                    return Err("expected one evaluation per batch");
                }
            } else if calls != [&Call::Entries(0..PACKET), &Call::Entries(PACKET..requests.entries)] {
                return Err("missing or repeated dictionary range");
            }
            let mut seen = vec![false; requests.batches.len()];
            if log.rows.len() != seen.len() || log.given.len() != seen.len() {
                return Err("missing dictionary batch");
            }
            for (&(batch, count), &value) in log.rows.iter().zip(&log.given) {
                let Some(&(code, rows)) = requests.batches.get(batch as usize) else {
                    return Err("unknown dictionary batch");
                };
                if seen[batch as usize] || rows as u64 != count || value != expression(code) {
                    return Err("wrong dictionary gather");
                }
                seen[batch as usize] = true;
            }
        }
        Trial::Remake(scope) => {
            let (n, cut) = shape(seed);
            let expected = [n, cut].map(|k| expression(k as usize));
            let mut calls = log.rebuilt.clone();
            calls.sort_unstable();
            let mut expected_calls = vec![(0, 0), (0, 1), (1, 0)];
            if scope {
                expected_calls.push((1, 1));
            }
            if log.memory != [if scope { 0 } else { 8 }, 16] || calls != expected_calls {
                return Err("wrong release or rebuild");
            }
            if log.given != expected.repeat(2) || log.rows != [(0, 1), (1, 1)] {
                return Err("changed after rebuild");
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

//! An expensive expression over fixed-width values, with constant-code
//! batches so the result can be recorded as one run per batch.
use std::ops::Range;

use super::{Facts, Script, script::*};
use scandal_next_core::seam::{Step, Value, Work, ExprId, Generation};
use super::{Check, Log, Rng, Trial, shape, shuffle};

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

impl Script {
    pub(super) fn values(&self, f: &mut Facts) -> u64 {
        let node = root();
        if let Trial::Expression(delta) = self.trial {
            let req = Requests::new(self.seed, delta);
            let n = req.batches.iter().map(|b| b.1).sum::<usize>();
            let shared = n >= req.entries;
            let values = node.child(1);
            let tables = (0..req.entries).step_by(PACKET).map(|start| {
                let end = (start + PACKET).min(req.entries);
                let trace = self.trace.clone();
                slot(Work::Eval(values.id().clone(), ExprId(0), Generation(0)), start as u64..end as u64,
                    &[], vec![], move |_| {
                        trace.lock().unwrap().evaluations.push(Call::Entries(start..end));
                        Ok(Step::Ready(Value::new((start..end).map(expression).collect::<Vec<_>>()), 0))
                    })
            }).collect();
            f.enter(0, &values, 0..n as u64, tables);
            let mut tail = Facts::new();
            let mut end = n as u64;
            for &batch in req.order.iter().rev() {
                let mut part = Facts::new();
                let (code, count) = req.batches[batch];
                let rows = end-count as u64..end;
                let inputs = if shared { vec![(0, (code/PACKET) as u32)] } else { vec![] };
                let trace = self.trace.clone();
                let emit = slot(Work::Emit, rows.clone(), &inputs, vec![], move |args| {
                    let v = if shared {
                        args.values[0].unwrap().downcast_ref::<Vec<u64>>().unwrap()[code%PACKET]
                    } else {
                        trace.lock().unwrap().evaluations.push(Call::Batch(batch));
                        expression(code)
                    };
                    Ok(Step::Ready(Value::new((batch as u64, v)), 0))
                });
                let at = batch as u16 + 1;
                part.enter(at, &node.child(0).child(batch as u32), rows.clone(), vec![emit]);
                if shared { part.ask(0, 0..2); }
                part.ask(at, 0..1);
                part.finish((at, 0), rows.clone());
                if end == n as u64 { tail = part; }
                else {
                    let mut split = Facts::new();
                    split.cut(end, part, tail);
                    tail = split;
                }
                end = rows.start;
            }
            f.append(tail);
            return n as u64;
        }
        let (n, cut) = shape(self.seed);
        let piece = |pass, key, input| {
            let log = self.trace.clone();
            slot(Work::Cell(node.child(key as u32).declare()), 0..1, &[], vec![], move |_| {
                log.lock().unwrap().rebuilt.push((pass, key));
                Ok(Step::Ready(Value::new(expression(input)), 8))
            })
        };
        let whole = matches!(self.trial, Trial::Remake(true));
        if !whole { f.enter(0, &node.child(1), 0..2, vec![piece(0, 1, cut as usize)]); }
        let pass = |i: u16| {
            let mut p = Facts::new();
            let rows = i as u64-1..i as u64;
            let mut slots = vec![piece(rows.start, 0, n as usize)];
            if whole { slots.push(piece(rows.start, 1, cut as usize)); }
            let out = slots.len() as u32;
            slots.push(self.collect(rows.clone(), &[(i, 0), if whole { (i, 1) } else { (0, 0) }]));
            p.enter(i, &node.child(i as u32 + 1), rows.clone(), slots);
            if !whole { p.ask(0, 0..1); }
            p.ask(i, 0..out+1);
            p.finish((i, out), rows);
            p
        };
        f.cut(1, pass(1), pass(2));
        2
    }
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

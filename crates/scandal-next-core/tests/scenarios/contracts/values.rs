//! An expensive expression over fixed-width values, with constant-code
//! batches so the result can be recorded as one run per batch.
use super::{*, script::*};
use scandal_next_core::seam::{Step, Value, ExprId, Generation};

const PACKET: usize = 1 << 16;

#[derive(Debug, PartialEq, Clone, PartialOrd, Eq, Ord)]
pub(super) enum Call { Entries(usize, usize), Batch(usize) }

fn requests(seed: u64, delta: i32) -> (usize, [(usize, usize); 5]) {
    let n = PACKET + 1 + Rng(seed).pick(PACKET);
    let rows = n.checked_add_signed(delta as isize).unwrap();
    let codes = [n - 1, 0, PACKET - 1, n - 1, PACKET];
    (n, std::array::from_fn(|i| (codes[i], (i+1)*rows/5 - i*rows/5)))
}

fn expression(entry: usize) -> u64 { 3 * entry as u64 + 7 }

impl Script {
    pub(super) fn values(&self, f: &mut Facts) -> u64 {
        let node = root();
        if let Trial::Expression(delta) = self.trial {
            let (entries, batches) = requests(self.seed, delta);
            let n = batches.iter().map(|b| b.1).sum::<usize>();
            let shared = n >= entries;
            let values = node.child(1);
            let tables = (0..entries).step_by(PACKET).map(|start| {
                let end = (start + PACKET).min(entries);
                let trace = self.trace.clone();
                slot(Work::Eval(values.id(), ExprId(0), Generation(0)), start as u64..end as u64,
                    &[], vec![], move |_| {
                        trace.lock().unwrap().evaluations.push(Call::Entries(start, end));
                        Ok(Step::Ready(Value::new((start..end).map(expression).collect::<Vec<_>>()), 0))
                    })
            }).collect();
            f.enter(0, &values, 0..n as u64, tables);
            let mut tail = Facts::new();
            let mut end = n as u64;
            let mut order = [0, 1, 2, 3, 4];
            shuffle(&mut order, self.seed);
            for batch in order.into_iter().rev() {
                let mut part = Facts::new();
                let (code, count) = batches[batch];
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
                else { tail = Facts::fork(end, part, tail); }
                end = rows.start;
            }
            f.append(tail);
            return n as u64;
        }
        let (n, cut) = shape(self.seed);
        let piece = |pass, key, input| {
            let log = self.trace.clone();
            slot(Work::Cell(node.child(key as u32).declare()), 0..1, &[], vec![(key as u32, 0..1)], move |_| {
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
            if i == 2 {
                slots[out as usize].spans.push((8, 0..1));
                slots.push(slot(Work::Cell(node.declare()), 0..1, &[], vec![(9, 0..1)], |_| ready(1)));
            }
            p.enter(i, &node.child(i as u32 + 1), rows.clone(), slots);
            if i == 2 { p.gate(i, out+1); }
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
    require(log.end == Some(Ok(())), "scan stranded")?;
    if let Expression(delta) = t {
        let (entries, batches) = requests(seed, delta);
        let mut calls = log.evaluations.clone();
        calls.sort_unstable();
        if delta < 0 {
            require(calls.into_iter().eq((0..5).map(Call::Batch)), "expected one evaluation per batch")?;
        } else {
            require(calls == [Call::Entries(0, PACKET), Call::Entries(PACKET, entries)], "missing or repeated dictionary range")?;
        }
        let mut actual: Vec<_> = log.rows.iter().copied().zip(log.given.iter().copied()).collect();
        actual.sort_unstable();
        let expected = batches.into_iter().enumerate().map(|(i, (code, n))| ((i as u64, n as u64), expression(code)));
        return require(log.rows.len() == log.given.len() && expected.eq(actual), "wrong dictionary gather");
    }
    let whole = t == Remake(true);
    let (n, cut) = shape(seed);
    let mut calls = log.rebuilt.clone();
    calls.sort_unstable();
    let mut expected = vec![(0, 0), (0, 1), (1, 0)];
    if whole { expected.push((1, 1)); }
    let reads = |v| log.reads.iter().filter(|r| r.0 == v).count();
    // One byte per piece plus its eight-byte value. The second gate adds one resident byte.
    require(reads(0) == 2 && reads(1) == 1 + usize::from(whole) && calls == expected &&
        log.memory == [if whole { 0 } else { 9 }, 19], "wrong release or rebuild")?;
    require(log.given == [n, cut].map(|k| expression(k as usize)).repeat(2) &&
        log.rows == [(0, 1), (1, 1)], "changed after rebuild")
}

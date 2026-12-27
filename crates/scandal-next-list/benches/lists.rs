#![allow(
    clippy::cast_possible_truncation,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
use std::fs;

use divan::{Bencher, black_box};
use scandal_next_list::{Mapping, RowSet};

const N: usize = 32_000;
const RATES: &[usize] = &[
    0, 1, 5, 10, 25, 50, 100, 200, 350, 500, 650, 800, 900, 999, 1000,
];
const MEANS: &[usize] = &[1, 4, 16, 64];

struct Batch {
    offsets: Vec<u64>,
    encoded: Vec<u16>,
    parents: RowSet,
}

// A resident list with frame-of-reference encoded integers. Both paths
// produce owned, rebased offsets and plain values. No filtering in setup.
type Output = (Vec<u64>, Vec<i64>);

fn decode(x: &u16) -> i64 {
    1_000_000 + i64::from(*x)
}

impl Batch {
    fn new(mean: usize, rate: usize) -> Self {
        let mut seed = 314159u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 32) as usize
        };
        let mut lengths: Vec<_> = (0..N / 2)
            .flat_map(|_| {
                let k = next() % (2 * mean + 1);
                [k, 2 * mean - k]
            })
            .collect();
        let mut ids: Vec<_> = (0..N as u64).collect();
        for i in 1..N {
            lengths.swap(i, next() % (i + 1));
            ids.swap(i, next() % (i + 1));
        }
        ids.truncate(rate * N / 1000);
        let mut offsets = vec![0];
        for n in lengths {
            offsets.push(offsets.last().unwrap() + n as u64);
        }
        let encoded = (0..N * mean).map(|_| next() as u16).collect();
        Self {
            offsets,
            encoded,
            parents: RowSet::from_indices(ids).unwrap(),
        }
    }

    fn selected(&self) -> Output {
        let map = Mapping::Offsets(&self.offsets)
            .resolve(&self.parents, None, self.encoded.len() as u64)
            .unwrap();
        let mut values = Vec::with_capacity(map.rows().len() as usize);
        map.rows().visit_runs(|r| {
            values.extend(
                self.encoded[r.start as usize..r.end as usize]
                    .iter()
                    .map(decode),
            );
        });
        (map.new_offsets().unwrap(), values)
    }

    fn whole(&self) -> Output {
        let all: Vec<_> = self.encoded.iter().map(decode).collect();
        if self.parents.len() == N as u64 {
            return (self.offsets.clone(), all);
        }
        let mut offsets = Vec::with_capacity(1 + self.parents.len() as usize);
        offsets.push(0);
        self.parents.visit_runs(|r| {
            let base = self.offsets[r.start as usize];
            let shift = *offsets.last().unwrap();
            offsets.extend(
                self.offsets[r.start as usize + 1..=r.end as usize]
                    .iter()
                    .map(|x| x - base + shift),
            );
        });
        let mut values = Vec::with_capacity(*offsets.last().unwrap() as usize);
        self.parents.visit_runs(|r| {
            values.extend_from_slice(
                &all[self.offsets[r.start as usize] as usize
                    ..self.offsets[r.end as usize] as usize],
            );
        });
        (offsets, values)
    }
}

#[divan::bench(consts = MEANS, args = RATES)]
fn select_first<const MEAN: usize>(b: Bencher, rate: usize) {
    let batch = Batch::new(MEAN, rate);
    assert_eq!(batch.selected(), batch.whole());
    b.bench(|| black_box(&batch).selected());
}

#[divan::bench(consts = MEANS, args = RATES)]
fn decode_first<const MEAN: usize>(b: Bencher, rate: usize) {
    let batch = Batch::new(MEAN, rate);
    b.bench(|| black_box(&batch).whole());
}

// Linux thread CPU for a busy host. Alternate the same two Divan bodies.
fn cpu() -> u64 {
    fs::read_to_string("/proc/thread-self/schedstat")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn measure(batch: &Batch, f: fn(&Batch) -> Output) -> u64 {
    let start = cpu();
    let mut i = 0;
    loop {
        for _ in 0..8 {
            black_box(f(black_box(batch)));
        }
        i += 8;
        let ns = cpu() - start;
        if ns >= 20_000_000 {
            return ns / i;
        }
    }
}

fn main() {
    if std::env::var_os("LIST_CPU").is_none() {
        return divan::main();
    }
    println!("mean permille elements selected_ns whole_ns");
    for &mean in MEANS {
        for &rate in RATES {
            let batch = Batch::new(mean, rate);
            let result = batch.selected();
            assert_eq!(result, batch.whole());
            let mut a = [0; 5];
            let mut b = [0; 5];
            for i in 0..5 {
                if i % 2 == 0 {
                    a[i] = measure(&batch, Batch::selected);
                    b[i] = measure(&batch, Batch::whole);
                } else {
                    b[i] = measure(&batch, Batch::whole);
                    a[i] = measure(&batch, Batch::selected);
                }
            }
            a.sort_unstable();
            b.sort_unstable();
            println!("{mean} {rate} {} {} {}", result.1.len(), a[2], b[2]);
        }
    }
}

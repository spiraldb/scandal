//! Shared by the two examples. A complete query is one line, even after repeats.
use std::fs::File;
use std::io::Read;

#[cfg(test)]
#[path = "pair_tests.rs"]
mod tests;

/// What reads in each arm: the host's own reader, the present engine, the new engine.
pub fn reader<'a>(arm: usize, native: &'a str, present: &'a str, cursor: &'a str) -> &'a str {
    [native, present, cursor][arm]
}

#[derive(Default, Clone, Copy)]
pub struct Sample {
    pub reads: u64,
    pub bytes: u64,
    pub batches: u64,
    pub cpu: u64,
    pub wall: u64,
}

pub fn io() -> (u64, u64, u64) {
    let mut buf = [0; 512];
    let n = File::open("/proc/self/io").unwrap().read(&mut buf).unwrap();
    let values = std::str::from_utf8(&buf[..n]).unwrap();
    let field = |name| {
        values
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    (field("syscr:"), field("rchar:"), n as u64)
}

pub struct Pairs {
    timed: bool,
    confirm: bool,
    round: usize,
    block: usize,
    samples: Vec<[Sample; 3]>,
}

impl Pairs {
    pub fn new(timed: bool) -> Self {
        Self {
            timed,
            confirm: false,
            round: 0,
            block: 1,
            samples: Vec::new(),
        }
    }

    pub fn confirmation() -> Self {
        Self {
            confirm: true,
            ..Self::new(true)
        }
    }

    pub fn order(&self) -> [usize; 3] {
        match self.round {
            0 => [0, 1, 2],
            1 => [2, 1, 0],
            _ => [[1, 2, 0], [2, 1, 0]][self.round % 2],
        }
    }

    pub fn record(&mut self, samples: [Sample; 3]) -> bool {
        self.round += 1;
        if self.timed && self.round == 1 {
            return true;
        }
        if self.timed && self.round == 2 {
            let [_, a, b] = samples;
            let outside = |x: u64, y: u64| x.abs_diff(y) * 20 > x;
            if self.confirm || outside(a.cpu, b.cpu) || outside(a.wall, b.wall) {
                // The screening observation decides only whether to repeat.
                // Four balanced blocks, sized once and equally for all arms.
                let slowest = samples.iter().map(|s| s.wall).max().unwrap().max(1);
                let target: u64 = if self.confirm {
                    1_000_000_000
                } else {
                    400_000_000
                };
                self.block = target.div_ceil(slowest).min(100) as usize;
                return true;
            }
        }
        self.samples.push(samples);
        self.round > 2 && self.samples.len() < 4 * self.block
    }

    pub fn emit(&self, query: &str, rows: u64) {
        let mut fields = vec![
            query.to_string(),
            rows.to_string(),
            self.samples.len().to_string(),
        ];
        for arm in 0..3 {
            let median = |metric: fn(Sample) -> u64| {
                let mut values: Vec<_> = self
                    .samples
                    .chunks_exact(self.block)
                    .map(|block| {
                        block.iter().map(|s| metric(s[arm])).sum::<u64>() / self.block as u64
                    })
                    .collect();
                values.sort_unstable();
                values[values.len() / 2]
                    .midpoint(values[(values.len() - 1) / 2])
                    .to_string()
            };
            fields.extend([
                median(|s| s.reads),
                median(|s| s.bytes),
                median(|s| s.batches),
                median(|s| s.cpu),
                median(|s| s.wall),
            ]);
        }
        println!("{}", fields.join(","));
    }
}

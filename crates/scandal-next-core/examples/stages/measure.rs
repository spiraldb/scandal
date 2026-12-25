use std::fs;
use std::time::Instant;

use super::{Case, Role::{self, *}};

#[derive(Clone, Copy)]
pub enum Change { Take(Role), Give(Role), Arrive, Park, Resume }

#[derive(Default)]
pub struct Log {
    pub core: u64,
    pub moves: usize,
    pub wakes: usize,
    pub events: Vec<(Instant, Change)>,
    pub finish: Option<Instant>,
}

fn core() -> u64 {
    fs::read_to_string("/proc/thread-self/schedstat").unwrap()
        .split_whitespace().next().unwrap().parse().unwrap()
}

impl Log {
    pub fn record(body: impl FnOnce(&mut Self)) -> Self {
        let mut log = Self::default();
        let start = core();
        body(&mut log);
        log.core = core() - start;
        log
    }

    pub fn mark(&mut self, change: Change) {
        self.events.push((Instant::now(), change));
    }
}

// Integrate actual parked worker time while any input was queued. Also
// measure device starvation while *all* workers were inside decode.
pub fn report(c: Case, round: usize, runs: (Instant, Vec<Vec<Log>>)) {
    // How long did the cold scan hold every slot with warm reads still to issue?
    let mut starved = 0.;
    if runs.1.len() == 2 {
        let mut flights = Vec::new();
        for (scan, logs) in runs.1.iter().enumerate() {
            for &(t, change) in logs.iter().flat_map(|l| &l.events) {
                match change {
                    Change::Give(Io) => flights.push((t, scan, 1)),
                    Change::Arrive => flights.push((t, scan, -1)),
                    _ => {}
                }
            }
        }
        flights.sort_unstable();
        let (mut warm, mut cold, mut last) = (0, 0, runs.0);
        for (time, id, delta) in flights {
            if warm < c.packets && cold == c.slots as i64 {
                starved += (time - last).as_secs_f64() * 1e3;
            }
            if id == 1 { cold += delta; } else if delta > 0 { warm += 1; }
            last = time;
        }
    }
    for (id, logs) in runs.1.into_iter().enumerate() {
        let cost = logs.iter().map(|l| l.core).sum::<u64>() as f64 / 1e6;
        let moves = logs.iter().map(|l| l.moves).sum::<usize>();
        let wakes = logs.iter().map(|l| l.wakes).sum::<usize>();
        let end = logs.iter().find_map(|l| l.finish).unwrap();
        let finish = (end - runs.0).as_secs_f64() * 1e3;
        let mut events: Vec<_> = logs.into_iter().flat_map(|l| l.events).collect();
        events.sort_unstable_by_key(|e| e.0);
        let (mut idle, mut empty, mut dry) = (0., 0., 0.);
        let (mut parked, mut decoding, mut flying, mut peak) = (0, 0, 0, 0);
        let mut queued = [(c.packets - c.resident()) as i64, 0, 0, c.resident() as i64];
        let wave = events.iter().take_while(|e| !matches!(e.1, Change::Arrive))
            .filter(|e| matches!(e.1, Change::Give(Io))).count();
        let mut last = runs.0;
        for (time, change) in events {
            let dt = (time - last).as_secs_f64() * 1e3;
            last = time;
            if queued.iter().any(|&q| q > 0) { idle += dt * parked as f64; }
            if decoding == c.workers && flying == 0 {
                if queued[1] > 0 { dry += dt; }
                else if queued[0] > 0 { empty += dt; }
            }
            match change {
                Change::Park => parked += 1,
                Change::Resume => parked -= 1,
                Change::Take(r) => {
                    queued[r as usize] -= 1;
                    if r == Cpu { decoding += 1; }
                }
                Change::Give(Explore) => queued[1] += 1,
                Change::Give(Io) => { flying += 1; peak = peak.max(flying); }
                Change::Arrive => { flying -= 1; queued[2] += 1; }
                Change::Give(Landing) => queued[3] += 1,
                Change::Give(Cpu) => decoding -= 1,
            }
        }
        assert_eq!((queued, parked, decoding, flying), ([0; 4], 0, 0, 0));
        let split = c.split.map(|(a,b)| {
            if c.workers < 4 { format!("w{a}") } else { (b-a).to_string() }
        }).join("/");
        println!("{},{},{},{round},{:?},{id},{},{finish:.3},{cost:.3},{moves},{wakes},{idle:.3},{empty:.3},{dry:.3},{peak},{wave},{starved:.3},{split}",
            c.name, c.workers, c.cost[3], c.mode, c.packets);
    }
}

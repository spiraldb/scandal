//! Prices observed in bytes per trip or bytes per second. Keep the worker drain
//! independent of the link. All samples in one stream have the same exact rate.
use super::{Check, Log, Rng, Trial};

pub(super) fn link(seed: u64) -> (u64, u64) {
    let mut r = Rng(seed);
    (1 + r.pick(50_000) as u64, 100 + r.pick(3_900) as u64) // µs, bytes/µs
}

// Trial inputs, not production tuning. Test below and exactly
// on each boundary, with no individual sample large enough by itself.
const BYTES: u64 = 1 << 20;
const MICROS: u64 = 1_000;

pub(super) fn samples(bytes_first: bool) -> [(u64, u64); 4] {
    // Four durations exactly representable by the packed window.
    let (unit, times) = if bytes_first { (4096, [128, 64, 32, 32]) }
                        else { (64, [512, 256, 192, 40]) };
    times.map(|us| (unit * us, us))
}

pub(super) fn run(t: Trial, seed: u64, broken: bool) -> Log {
    let (latency, bandwidth) = link(seed);
    let mut log = Log::default();
    match t {
        Trial::RoundTrip => {
            for drain in [bandwidth / 4, bandwidth * 4] {
                log.prices.push(latency * if broken { drain } else { bandwidth });
            }
        }
        Trial::Rate(bytes_first) => {
            let mut rate = bandwidth * 1_000_000;
            let (mut bytes, mut time) = (0, 0);
            for (b, dt) in samples(bytes_first) {
                bytes += b;
                time += dt;
                if broken || bytes >= BYTES || time >= MICROS {
                    rate = bytes * 1_000_000 / time;
                }
                log.prices.push(rate);
            }
        }
        _ => unreachable!(),
    }
    log.end = Some(Ok(()));
    log
}

pub(super) fn check(t: Trial, seed: u64, log: &Log) -> Check {
    let (latency, bandwidth) = link(seed);
    match t {
        Trial::RoundTrip if log.prices != [latency * bandwidth; 2] =>
            return Err("wrong round trip price"),
        Trial::Rate(bytes_first) => {
            let prior = bandwidth * 1_000_000;
            let measured = if bytes_first { 4_096_000_000 } else { 64_000_000 };
            if log.prices != [prior, prior, prior, measured] {
                return Err("rate changed at wrong threshold");
            }
        }
        _ => {}
    }
    if log.end != Some(Ok(())) || !log.rows.is_empty() {
        return Err("wrong output or end");
    }
    Ok(())
}

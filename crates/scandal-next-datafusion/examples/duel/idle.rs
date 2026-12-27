//! What the workers did, and the line that says so.
use std::collections::BTreeMap;

use scandal_next_datafusion::trace::{Did, Trace};

use crate::cases::OUT;
use crate::{Sample, median};

pub const HEAD: &str = "case arm workers | wall ms (least-most) | over ideal | cpu ms | over needed | all at work ms (of lanes) | idle ms: start wake read peer look end | why | user ms | kernel ms | sleeps | forced | faults | reads | MB | peak MB | handed | visits";

/// Worker time that went into no step, in ns over all workers.
#[derive(Default, Clone)]
pub struct Idle {
    /// Before the first step.
    start: u64,
    /// Told to look, and not running yet.
    wake: u64,
    /// Nobody told it, and a read was under way.
    read: u64,
    /// Nobody told it, and only its peers were at work.
    peer: u64,
    /// Steps that found nothing.
    look: u64,
    /// After its last step.
    end: u64,
    /// When the last of the workers got its first work, and how many got any.
    all: u64,
    lanes: usize,
    pub handed: u64,
    pub reads: u64,
    pub bytes: u64,
    wakes: Vec<u64>,
    /// Sleep by what the engine said was in the way.
    why: BTreeMap<&'static str, u64>,
}

impl Idle {
    pub fn of(mut trace: Trace, from: u64, to: u64, partitions: usize) -> Self {
        let mut idle = Self::default();
        trace.notified.sort_unstable();
        trace.reads.sort_unstable();
        // Time with a read under way, as disjoint spans.
        let mut reading: Vec<(u64, u64)> = vec![];
        for &(start, end, bytes) in &trace.reads {
            idle.reads += 1;
            idle.bytes += bytes as u64;
            match reading.last_mut() {
                Some(last) if start <= last.1 => last.1 = last.1.max(end),
                _ => reading.push((start, end)),
            }
        }
        let read_in = |from: u64, to: u64| {
            let first = reading.partition_point(|span| span.1 <= from);
            reading[first..]
                .iter()
                .take_while(|span| span.0 < to)
                .map(|span| span.1.min(to) - span.0.max(from))
                .sum::<u64>()
        };
        for lane in &trace.lanes {
            idle.start += lane.first().map_or(0, |event| event.from - from);
            idle.end += lane.last().map_or(0, |event| to - event.to);
            if let Some(first) = lane
                .iter()
                .find(|event| matches!(event.did, Did::Work | Did::Output))
            {
                idle.all = idle.all.max(first.from - from);
                idle.lanes += 1;
            }
            for event in lane {
                match event.did {
                    Did::Look => idle.look += event.to - event.from,
                    Did::Output => idle.handed += 1,
                    Did::Work => {}
                    Did::Sleep => {
                        let told = trace
                            .notified
                            .get(trace.notified.partition_point(|at| *at < event.from))
                            .copied()
                            .unwrap_or(event.to)
                            .min(event.to);
                        let reads = read_in(event.from, told);
                        idle.wake += event.to - told;
                        idle.wakes.push(event.to - told);
                        idle.read += reads;
                        idle.peer += told - event.from - reads;
                        *idle.why.entry(event.why).or_default() += event.to - event.from;
                    }
                }
            }
        }
        idle.start += (partitions - trace.lanes.len()) as u64 * (to - from);
        idle
    }
}

/// From the recording of the case.
pub struct Ideal {
    needed: u64,
    wall: u64,
}

fn number(text: &str, key: &str) -> Option<u64> {
    let (_, rest) = text.split_once(&format!("\"{key}\":"))?;
    rest[..rest.find([',', '}'])?].trim().parse().ok()
}

impl Ideal {
    pub fn read(case: &str, workers: usize) -> Option<Self> {
        let text = std::fs::read_to_string(format!("{OUT}/{case}/scan.json")).ok()?;
        let needed = number(&text, "needs_cpu_ns")?;
        let wall = (needed / workers as u64)
            .max(number(&text, "longest_ns")?)
            .max(number(&text, "device_ns")?);
        Some(Self { needed, wall })
    }
}

pub fn print(
    case: &str,
    arm: &str,
    workers: usize,
    samples: &[Sample],
    heap: u64,
    ideal: Option<&Ideal>,
) {
    let ms = |ns: u64| format!("{:.1}", ns as f64 / 1e6);
    let over = |ns: u64, of: Option<u64>| {
        of.map_or(String::new(), |of| {
            format!("{:.2}", ns as f64 / of.max(1) as f64)
        })
    };
    let mid = |of: &dyn Fn(&Idle) -> u64| median(samples, |sample| of(&sample.idle));
    let (wall, cpu) = (
        median(samples, |s| s.wall),
        median(samples, |s| s.usage.user + s.usage.kernel),
    );
    let idle = [
        mid(&|i| i.start),
        mid(&|i| i.wake),
        mid(&|i| i.read),
        mid(&|i| i.peer),
        mid(&|i| i.look),
        mid(&|i| i.end),
    ]
    .map(ms)
    .join(" ");
    let middle = samples
        .iter()
        .find(|sample| sample.wall == wall)
        .expect("the median");
    let mut why: Vec<_> = middle
        .idle
        .why
        .iter()
        .filter(|(why, _)| !why.is_empty())
        .collect();
    why.sort_unstable_by_key(|(_, ns)| std::cmp::Reverse(**ns));
    let why = why
        .iter()
        .take(3)
        .map(|(why, ns)| format!("{why} {}", ms(**ns)))
        .collect::<Vec<_>>()
        .join(", ");
    let visits = median(samples, |s| s.visits);
    // Whole ticks of the kernel's clock are too coarse for one run, so these are means.
    let mean = |of: &dyn Fn(&crate::Usage) -> u64| {
        samples.iter().map(|sample| of(&sample.usage)).sum::<u64>() / samples.len() as u64
    };
    let usage = format!(
        "{} | {} | {} | {} | {}",
        ms(mean(&|u| u.user)),
        ms(mean(&|u| u.kernel)),
        mean(&|u| u.sleeps),
        mean(&|u| u.forced),
        mean(&|u| u.faults)
    );
    let (least, most) = (
        samples.iter().map(|s| s.wall).min().unwrap(),
        samples.iter().map(|s| s.wall).max().unwrap(),
    );
    let line = format!(
        "{case} {arm} {workers} | {} ({}-{}) | {} | {} | {} | {} ({}) | {idle} | {why} | {usage} | {} | {:.1} | {:.1} | {} | {}",
        ms(wall),
        ms(least),
        ms(most),
        over(wall, ideal.map(|i| i.wall)),
        ms(cpu),
        over(cpu, ideal.map(|i| i.needed)),
        ms(mid(&|i| i.all)),
        mid(&|i| i.lanes as u64),
        mid(&|i| i.reads),
        mid(&|i| i.bytes) as f64 / 1e6,
        heap as f64 / 1e6,
        mid(&|i| i.handed),
        if cfg!(feature = "counts") {
            visits.to_string()
        } else {
            String::new()
        }
    );
    println!("{line}");
    let dir = std::env::var("DUEL_RESULTS").unwrap_or_else(|_| format!("{OUT}/results"));
    let _ = std::fs::create_dir_all(&dir);
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(format!("{dir}/{workers}"))
    {
        let _ = std::io::Write::write_all(&mut file, format!("{line}\n").as_bytes());
    }
}

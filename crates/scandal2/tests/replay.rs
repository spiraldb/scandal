//! Discrete-event replay. All times are virtual ticks, including host dispatch.
#![allow(clippy::tests_outside_test_module, clippy::expect_used)]

use scandal2::{Action, Completion, Compute, Error, Kind, Layout, Read, Region, Scheduler};
use std::collections::BTreeSet;
use std::sync::Arc;

const READS: usize = 2;
const CPUS: usize = 1;
const BYTES: usize = 24;

struct Skewed;

impl Layout for Skewed {
    fn len(&self) -> u64 {
        5
    }

    fn region(&self, ordinal: u64) -> Region {
        Region {
            metadata: matches!(ordinal, 0 | 2 | 3),
            bytes: 8,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Job {
    Metadata(u64),
    Payload(u64),
    Cpu(u64),
}

use Job::{Cpu, Metadata, Payload};

impl Job {
    fn ordinal(self) -> u64 {
        match self {
            Metadata(i) | Payload(i) | Cpu(i) => i,
        }
    }

    fn completion(self, fault: Option<Job>) -> Completion {
        match self {
            Metadata(ordinal) => Completion::Metadata {
                ordinal,
                keep: ordinal != 3,
            },
            Payload(i) => Completion::Payload(i),
            Cpu(ordinal) if fault == Some(self) => Completion::ComputeFailed(Compute { ordinal }),
            Cpu(i) => Completion::Computed(i),
        }
    }
}

struct Flight {
    job: Job,
    start: u64,
    end: u64,
}

#[derive(Default)]
struct Replay {
    now: u64,
    flights: Vec<Flight>,
    grants: BTreeSet<u64>,
    finished: Vec<(u64, Job)>,
    cpu_queue: u64,
    dispatch: u64,
    read_service: u64,
    cpu_service: u64,
    overlap: u64,
}

impl Replay {
    fn submit(&mut self, job: Job) {
        let i = job.ordinal();
        if matches!(job, Metadata(_)) || (job == Payload(i) && !Skewed.region(i).metadata) {
            assert!(self.grants.insert(i));
        }
        assert!(self.grants.contains(&i));
        let (delay, service) = match job {
            Metadata(0) => (1, 20),
            Metadata(_) | Payload(2) => (1, 1),
            Payload(_) => (1, 2),
            Cpu(_) => {
                let (ready, _) = self
                    .finished
                    .iter()
                    .find(|(_, done)| *done == Payload(i))
                    .expect("CPU grant before payload completion");
                self.cpu_queue += self.now - ready;
                (2, 6)
            }
        };
        self.dispatch += delay;
        let start = self.now + delay;
        self.flights.push(Flight {
            job,
            start,
            end: start + service,
        });
    }

    fn advance(&mut self) -> Job {
        let (index, next) = self
            .flights
            .iter()
            .enumerate()
            .min_by_key(|(_, flight)| flight.end)
            .expect("stalled without any scheduled completion");
        // All remaining flights finish at or after this boundary. Overlap
        // starts once the first read and the first CPU job are both serving.
        let end = next.end;
        let mut read = end;
        let mut cpu = end;
        for flight in &self.flights {
            let start = flight.start.max(self.now).min(end);
            if matches!(flight.job, Cpu(_)) {
                self.cpu_service += end - start;
                cpu = cpu.min(start);
            } else {
                self.read_service += end - start;
                read = read.min(start);
            }
        }
        self.overlap += end - read.max(cpu);
        self.now = end;
        let job = self.flights.remove(index).job;
        self.finished.push((end, job));
        job
    }

    fn run(fault: Option<Job>) -> Self {
        // Four region slots leave the three-buffer byte grant as the binding limit.
        let mut core = Scheduler::new(Arc::new(Skewed), 4, BYTES).expect("valid grant");
        let mut host = Self::default();
        let mut error = None;
        loop {
            assert_eq!(core.error(), error);
            assert_eq!(core.metrics().retained, host.grants.len() * 8);
            assert!(core.metrics().peak_bytes <= BYTES);
            for &i in &host.grants {
                assert!(core.retains(i));
            }
            let busy = host
                .flights
                .iter()
                .filter(|f| matches!(f.job, Cpu(_)))
                .count();
            let reads = host.flights.len() - busy;
            assert!(reads <= READS && busy <= CPUS);
            match core.poll_with_capacity(READS - reads, CPUS - busy) {
                Action::Read(Read { kind, ordinal }) => {
                    assert!(error.is_none() && reads < READS);
                    host.submit(match kind {
                        Kind::Metadata => Metadata(ordinal),
                        Kind::Payload => Payload(ordinal),
                    });
                }
                Action::Compute(task) => {
                    assert!(error.is_none() && busy < CPUS);
                    host.submit(Cpu(task.ordinal));
                }
                Action::Wait => {
                    let job = host.advance();
                    core.complete(job.completion(fault))
                        .expect("valid completion");
                    if Some(job) == fault {
                        error = Some(Error::Failed(job.ordinal()));
                        // Only submitted work still owns a buffer during drain.
                        host.grants = host.flights.iter().map(|f| f.job.ordinal()).collect();
                    } else if error.is_some() || matches!(job, Cpu(_) | Metadata(3)) {
                        assert!(host.grants.remove(&job.ordinal()));
                    }
                }
                Action::Done => {
                    assert!(host.flights.is_empty() && host.grants.is_empty());
                    assert_eq!(core.metrics().retained, 0);
                    assert_eq!(core.error(), fault.map(|job| Error::Failed(job.ordinal())));
                    return host;
                }
            }
        }
    }
}

#[test]
fn slow_metadata_overlaps_later_payload_and_compute() {
    let replay = Replay::run(None);
    assert_eq!(
        replay.finished,
        [
            (3, Payload(1)),
            (5, Metadata(2)),
            (7, Payload(2)),
            (11, Cpu(1)),
            (13, Metadata(3)),
            (16, Payload(4)),
            (19, Cpu(2)),
            (21, Metadata(0)),
            (24, Payload(0)),
            (27, Cpu(4)),
            (35, Cpu(0)),
        ]
    );
    assert_eq!(replay.cpu_queue, 4 + 3 + 3);
    assert_eq!(replay.dispatch, 7 + 4 * 2);
    assert_eq!(replay.read_service, 29);
    assert_eq!(replay.cpu_service, 24);
    // [5, 11), [13, 19), and [22, 24). Dispatch never counts as service.
    assert_eq!(replay.overlap, 14);
}

#[test]
fn failure_releases_queued_payload_and_drains_slow_metadata() {
    let replay = Replay::run(Some(Cpu(2)));
    assert_eq!(
        &replay.finished[5..],
        &[(16, Payload(4)), (19, Cpu(2)), (21, Metadata(0))]
    );
}

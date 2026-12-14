//! Replay each policy from a cold scheduler. Only the response times and contents
//! are known to this host. The worker sees ordinary remote objects and wakeups.

use std::env;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalRead, PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{Plan, gt, lit, root};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, PAGE_BYTES, Page, PositiveIndex, run_trace, with_fallback};

const TURN_NS: u64 = 100_000;
const PAGE_RTT_NS: u64 = scandal::kernel::ObjectLatencyProfile::DEFAULT_OBJECT_STORE_RTT_NS;
const NS_PER_BYTE: u64 = 10;
const INDEX_AT_TURN: u64 = TURN_NS - NS_PER_BYTE;

// (CSV key, index first byte, delay before honoring a self-wake).
// None waits for the next completion, even if the worker is already ready.
const ARRIVALS: &[(&str, u64, Option<u64>)] = &[
    ("early", TURN_NS - 2 * NS_PER_BYTE, Some(TURN_NS)),
    ("late", PAGE_RTT_NS, Some(TURN_NS)),
    ("warm", 20_000, Some(TURN_NS)),
    ("close", 110_000, Some(TURN_NS)),
    ("before", INDEX_AT_TURN - 1, Some(TURN_NS)),
    ("equal", INDEX_AT_TURN, Some(TURN_NS)),
    ("after", INDEX_AT_TURN + 1, Some(TURN_NS)),
    ("collision", PAGE_RTT_NS + TURN_NS - 5, Some(TURN_NS)),
    ("during", PAGE_RTT_NS + TURN_NS + 1, Some(TURN_NS)),
    ("slow", 80_000_000, Some(TURN_NS)),
    ("immediate", PAGE_RTT_NS, Some(0)),
    ("gated", PAGE_RTT_NS, None),
];

#[derive(Clone, Copy)]
struct Case {
    manifest: bool,
    limits: IoLimits,
    index_rtt: u64,
    recheck: Option<u64>,
    value: u8,
    policy: EvidencePolicy,
}

#[derive(Default, Debug, PartialEq)]
struct Timing {
    submit: Option<u64>,
    complete: Option<u64>,
}

#[derive(Default, Debug, PartialEq)]
struct Sample {
    index: Timing,
    page: Timing,
    bytes: usize,
    gets: usize,
    peak_io: usize,
    stalls: usize,
    decodes: usize,
    wasted_page_bytes: usize,
    discarded_probe_bytes: usize,
    first: Option<u64>,
    done: u64,
    drain: u64,
}

struct Link {
    now: u64,
    link_free_ns: u64,
    pending: Vec<(u64, PhysicalRead)>,
    index: ReadTarget,
    page: ReadTarget,
    case: Case,
    sample: Sample,
}

impl Link {
    // Scheduler gauges sampled at event boundaries. This excludes arbitrary
    // working memory and the host's simulation buffers.
    fn sample_io(&mut self, io: &IoScheduler) {
        let state = io.resource_snapshot();
        self.sample.peak_io = self
            .sample
            .peak_io
            .max(state.in_flight_bytes + state.reclaimable_host_bytes);
    }

    fn dispatch(&mut self, io: &IoScheduler) {
        let mut reads = Vec::new();
        io.take_reads(self.case.limits.concurrency, &mut reads);
        for read in reads {
            let (target, timing, latency) = if read.object == self.index.object {
                (self.index, &mut self.sample.index, self.case.index_rtt)
            } else {
                (self.page, &mut self.sample.page, PAGE_RTT_NS)
            };
            assert_eq!(read.object, target.object);
            assert_eq!(read.read, target.read);
            assert!(timing.submit.replace(self.now).is_none(), "duplicate GET");
            self.sample.gets += 1;
            self.sample.bytes += read.read.len();
            self.pending.push((self.now + latency, read));
        }
        self.sample_io(io);
    }

    // Responses share a non-preemptive link in order of first byte readiness.
    // A worker turn during a transfer advances now without restarting service.
    fn next(&self) -> Option<(usize, u64)> {
        self.pending
            .iter()
            .enumerate()
            .min_by_key(|(_, (ready, _))| *ready)
            .map(|(i, (ready, read))| {
                (
                    i,
                    self.link_free_ns.max(*ready) + read.read.len() as u64 * NS_PER_BYTE,
                )
            })
    }

    fn complete(&mut self, io: &IoScheduler, i: usize, finish: u64) {
        let (_, read) = self.pending.remove(i);
        assert!(finish >= self.now);
        self.now = finish;
        self.link_free_ns = finish;
        let value = if read.object == self.index.object {
            self.sample.index.complete = Some(finish);
            u8::from(self.case.value > 0)
        } else {
            self.sample.page.complete = Some(finish);
            self.case.value
        };
        let bytes = BufferHandle::new_host(ByteBuffer::from(vec![value; read.read.len()]));
        io.complete(read.id, Ok(PhysicalReadResult::new(bytes, None)));
        self.sample_io(io);
    }
}

impl Case {
    async fn replay(self, trace: bool) -> VortexResult<Sample> {
        let io = Arc::new(IoScheduler::new(self.limits, None));
        let target = |path, len| {
            let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
            ReadTarget::new(object, ByteRead::range(0, len))
        };
        let index = target("s3://fixture/index", 1);
        let page = target("s3://fixture/page", PAGE_BYTES);
        let decodes = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(Plan::Indexed {
            index: Arc::new(PositiveIndex(index)),
            data: Arc::new(Plan::Leaf(Arc::new(Page {
                data: DataPage(page),
                extra: None,
                decodes: Arc::clone(&decodes),
            }))),
        });
        let plan = with_fallback(first, self.manifest);
        let filter = gt(root(), lit(0_u64)).bind(&ID)?;
        let request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&ID));
        let mut builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
                .with_options(ScanOptions::new().with_evidence_policy(self.policy))
                .with_row_limit(1);
        if trace {
            builder = builder.with_evidence_observer(|event| eprintln!("{event:?}"));
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut link = Link {
            now: 0,
            link_free_ns: 0,
            pending: Vec::new(),
            index,
            page,
            case: self,
            sample: Sample::default(),
        };
        let mut ids = Vec::new();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut turns = 0;
        loop {
            turns += 1;
            assert!(turns < 100, "worker failed to make progress");
            let step = worker.step()?;
            link.dispatch(&io);
            let batch = match step {
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(batch) => Some(batch),
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute()?)?;
                    continue;
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Blocked(waiter) => {
                    // A worker self-wake gives the driver one turn to see a
                    // completion first. Otherwise advance only on real events.
                    if waiter.has_advanced() {
                        if let Some((i, finish)) = link.next() {
                            match self.recheck {
                                Some(delay) if link.now + delay < finish => link.now += delay,
                                _ => link.complete(&io, i, finish),
                            }
                        }
                    } else {
                        link.sample.stalls += 1;
                        // Register the actual executor waker before delivery.
                        // The next host poll must come from the completion.
                        let mut wake = pin!(waiter.wait());
                        poll_fn(|cx| {
                            if wake.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(());
                            }
                            while !waiter.has_advanced() {
                                let (i, finish) =
                                    link.next().expect("blocked without a wake source");
                                link.complete(&io, i, finish);
                                if !waiter.has_advanced() {
                                    link.dispatch(&io);
                                }
                            }
                            Poll::Pending
                        })
                        .await;
                    }
                    continue;
                }
            };
            if let Some(batch) = batch.filter(|batch| !batch.is_empty()) {
                link.sample.first.get_or_insert(link.now);
                ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
            }
        }
        link.sample.done = link.now;
        // Submitted probes still consume bandwidth after the query finishes.
        if link.sample.index.submit.is_some() && link.sample.index.complete.is_none() {
            link.sample.discarded_probe_bytes = index.read.len();
        }
        drop(worker);
        while let Some((i, finish)) = link.next() {
            link.complete(&io, i, finish);
        }
        assert_eq!(io.resource_snapshot(), Default::default());
        let expected = [u64::from(self.value), 1].into_iter().find(|&id| id > 0);
        assert_eq!(ids, expected.into_iter().collect::<Vec<_>>());
        link.sample.drain = link.now;
        link.sample.decodes = decodes.load(Ordering::Relaxed);
        if link.sample.decodes == 0 && link.sample.page.submit.is_some() {
            link.sample.wasted_page_bytes = PAGE_BYTES as usize;
        }
        Ok(link.sample)
    }
}

impl Sample {
    fn check(&self, case: Case) {
        let fits = case.limits.concurrency > 1 && case.limits.in_flight_bytes > PAGE_BYTES as usize;
        let probe = match case.policy {
            EvidencePolicy::Adaptive => fits,
            EvidencePolicy::WaitForEvidence => true,
            EvidencePolicy::SkipOptionalEvidence => false,
        };
        let index_finish = case.index_rtt + NS_PER_BYTE;
        let race = case.recheck.filter(|&delay| {
            case.policy == EvidencePolicy::Adaptive && fits && delay < index_finish
        });
        let positive = case.value > 0;
        assert_eq!(self.index.submit, probe.then_some(0));
        let payload = match (probe, race) {
            (false, _) => Some(0),
            (true, Some(delay)) => Some(delay),
            (true, None) => positive.then_some(index_finish),
        };
        assert_eq!(self.page.submit, payload);
        // Independent two-response oracle. Whichever response starts first
        // owns the link until its last byte. The index wins a tie by FIFO.
        let page_first = race.is_some_and(|delay| delay + PAGE_RTT_NS < case.index_rtt);
        let finish = payload.map(|start| {
            let ready = start + PAGE_RTT_NS;
            let service = if probe && !page_first {
                ready.max(index_finish)
            } else {
                ready
            };
            service + u64::from(PAGE_BYTES) * NS_PER_BYTE
        });
        let proof = if page_first {
            case.index_rtt.max(finish.expect("page required")) + NS_PER_BYTE
        } else {
            index_finish
        };
        assert_eq!(self.index.complete, probe.then_some(proof));
        assert_eq!(self.page.complete, finish);
        // The driver polls on each wake. A page arriving alone must wake it
        // to run the residual. A probe visible on that same turn takes priority.
        let discarded = probe && finish.is_some_and(|page| page < proof);
        let decode = positive || !probe || discarded;
        assert_eq!(self.decodes > 0, decode);
        assert_eq!(self.discarded_probe_bytes, usize::from(discarded));
        let wasted = finish.is_some() && !decode;
        assert_eq!(
            self.wasted_page_bytes,
            usize::from(wasted) * PAGE_BYTES as usize
        );
        let first = if decode {
            finish.expect("page required")
        } else {
            proof
        };
        assert_eq!(self.first, Some(first));
        assert_eq!(self.done, first);
        assert_eq!(Some(self.drain), self.index.complete.max(finish));
        if race.is_some() {
            assert_eq!(self.peak_io, PAGE_BYTES as usize + 1);
        }
    }

    fn print(&self, key: &str) {
        let time = |ns: Option<u64>| ns.map(|v| v.to_string()).unwrap_or_default();
        println!(
            "{key},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            time(self.index.submit),
            time(self.index.complete),
            time(self.page.submit),
            time(self.page.complete),
            time(self.first),
            self.done,
            self.drain,
            self.bytes,
            self.gets,
            self.peak_io,
            self.decodes,
            self.wasted_page_bytes,
            self.stalls,
            self.discarded_probe_bytes,
        );
    }
}

fn cases(host: &str) -> Vec<(String, Case)> {
    let mut cases = Vec::new();
    for (layout, manifest) in [("simple", false), ("million", true)] {
        for (grant, bytes) in [
            ("4095", 4095),
            ("4096", 4096),
            ("4097", 4097),
            ("default", IoLimits::default().in_flight_bytes),
        ] {
            for concurrency in [1, 2] {
                for &(arrival, index_rtt, recheck) in ARRIVALS {
                    for value in [0, 2] {
                        for (name, policy) in [
                            ("read", EvidencePolicy::SkipOptionalEvidence),
                            ("wait", EvidencePolicy::WaitForEvidence),
                            ("adaptive", EvidencePolicy::Adaptive),
                        ] {
                            let key = format!(
                                "{host},{layout},{grant},{concurrency},{arrival},{value},{name}"
                            );
                            let case = Case {
                                manifest,
                                limits: IoLimits::new(bytes, concurrency),
                                index_rtt,
                                recheck,
                                value,
                                policy,
                            };
                            cases.push((key, case));
                        }
                    }
                }
            }
        }
    }
    cases
}

fn matrix(csv: bool) -> VortexResult<()> {
    let select = csv
        .then(|| env::var("SCANDAL_FRONTIER_CASE").ok())
        .flatten();
    let trace = csv && env::var_os("SCANDAL_FRONTIER_TRACE").is_some();
    let mut repeat = 1;
    if csv {
        if let Ok(count) = env::var("SCANDAL_FRONTIER_REPEAT") {
            repeat = count.parse::<usize>().expect("positive repetition count");
            assert!(repeat > 0);
        }
        println!(
            "host,layout,grant,concurrency,arrival,value,policy,index_submit_ns,index_complete_ns,page_submit_ns,page_complete_ns,first_ns,done_ns,drain_ns,bytes,gets,peak_io_bytes,decodes,wasted_page_bytes,stalls,discarded_probe_bytes"
        );
    }
    let mut found = false;
    for (name, host) in [("fixed", Host::Fixed), ("tokio", Host::Tokio)] {
        let mut rows = cases(name);
        rows.retain(|(key, _)| select.as_ref().is_none_or(|want| key == want));
        if rows.is_empty() {
            continue;
        }
        found = true;
        run_trace(host, async move {
            for (key, case) in rows {
                if trace {
                    eprintln!("case={key}");
                }
                let sample = case.replay(trace).await?;
                for _ in 1..repeat {
                    assert_eq!(case.replay(trace).await?, sample, "{key}");
                }
                if csv {
                    sample.print(&key);
                } else {
                    sample.check(case);
                }
            }
            Ok(())
        })?;
    }
    assert!(found, "unknown SCANDAL_FRONTIER_CASE {select:?}");
    Ok(())
}

#[test]
fn replay_dispatch_boundary() -> VortexResult<()> {
    matrix(false)
}

#[test]
fn same_late_index_across_host_turns() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        run_trace(host, async {
            for value in [0, 2] {
                let run = |recheck| {
                    Case {
                        manifest: false,
                        limits: IoLimits::new(4097, 2),
                        index_rtt: PAGE_RTT_NS,
                        recheck,
                        value,
                        policy: EvidencePolicy::Adaptive,
                    }
                    .replay(false)
                };
                let immediate = run(Some(0)).await?;
                let delayed = run(Some(TURN_NS)).await?;
                let gated = run(None).await?;
                assert_eq!(immediate.index, delayed.index);
                assert_eq!(delayed.index, gated.index);
                if value == 0 {
                    assert_eq!(immediate.first, delayed.first);
                    assert_eq!(delayed.first, gated.first);
                    assert_eq!(gated.bytes, 1);
                    assert_eq!(immediate.bytes, delayed.bytes);
                    assert_eq!(delayed.wasted_page_bytes, PAGE_BYTES as usize);
                } else {
                    assert_eq!(immediate.bytes, delayed.bytes);
                    assert_eq!(delayed.bytes, gated.bytes);
                    assert!(immediate.done < delayed.done && delayed.done < gated.done);
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Use --ignored --nocapture. SCANDAL_FRONTIER_CASE selects a comma-separated
/// seven-column key, e.g. fixed,simple,4096,2,late,2,adaptive. Set
/// SCANDAL_FRONTIER_REPEAT to repeat in one host for external CPU measurements
/// or SCANDAL_FRONTIER_TRACE to log the online decisions on stderr.
#[test]
#[ignore = "offline counterfactual measurements"]
fn replay_csv() -> VortexResult<()> {
    matrix(true)
}

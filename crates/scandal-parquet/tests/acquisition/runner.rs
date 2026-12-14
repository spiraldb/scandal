//! One ordered worker. A single scheduling domain and disabled fusion
//! isolate dependent reads. Concurrent reads share a dispatch deadline.

use std::ops::Range;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use parking_lot::Mutex;
use scandal::SegmentBudget;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::{LateMaterializationMode, ObjectLatencyProfile};
use scandal::operator::scan::{EvidenceEvent, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::Plan;
use scandal_parquet::pages::trim_thread_local_page_caches;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Case, First, Fixture, Trial};

#[derive(Default)]
pub(super) struct Sample {
    pub rows: usize,
    pub bytes: u64,
    ranges: Vec<Range<u64>>,
    waves: usize,
    first_wave: usize,
    peak_reads: usize,
    sampled_bytes: usize,
    first_ns: u128,
    wall_ns: u128,
    hits: [usize; 4],
    unique: usize,
}

impl Fixture {
    pub fn scan(&self, trial: Trial) -> VortexResult<Sample> {
        let profile = if trial.delay.is_zero() {
            ObjectLatencyProfile::in_memory()
        } else {
            ObjectLatencyProfile {
                rtt_ns: u64::try_from(trial.delay.as_nanos())?,
                ..ObjectLatencyProfile::object_store()
            }
        };
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("acquisition.parquet"),
            16,
            None,
            Some(u64::try_from(self.bytes.len())?),
        )
        .with_latency_profile(profile);
        let file = self.open(&spec)?;
        let pages = self.pages(&file)?;
        let request = self.request(&file, trial.first, trial.shared)?;
        let plan = Arc::new(Plan::Lazy(Arc::new(file)));
        let budget = SegmentBudget::new(64 << 20);
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(io.register(spec), self.bytes.clone());
        let trace = trial
            .observe
            .then(|| Arc::new(Mutex::new(Vec::<String>::new())));
        let mut output = vec![Vec::<u64>::new(); 2 + usize::from(trial.shared)];
        let mut sample = Sample::default();
        let options = ScanOptions::new()
            .with_evidence_policy(trial.policy)
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate);
        trim_thread_local_page_caches();
        let start = Instant::now();
        let mut builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
                .with_options(options);
        let observations = trial.observe.then(|| Arc::new(Mutex::new(Vec::new())));
        #[cfg(feature = "page-trace")]
        let mut diagnostics = None;
        if let (Some(trace), Some(observations)) = (&trace, &observations) {
            let events = Arc::clone(trace);
            let observed = Arc::clone(observations);
            let observe = move |event| {
                events
                    .lock()
                    .push(format!("{} {event:?}", start.elapsed().as_nanos()));
                observed.lock().push(event);
            };
            #[cfg(feature = "page-trace")]
            {
                let (d, b) = super::trace::Trace::attach(builder, observe);
                diagnostics = Some(d);
                builder = b;
            }
            #[cfg(not(feature = "page-trace"))]
            {
                builder = builder.with_evidence_observer(observe);
            }
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut ctx = scan.session().create_execution_ctx();
        for step in 0..10_000 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let run = || work.execute_with(&mut ctx);
                    #[cfg(feature = "page-trace")]
                    let result = match &mut diagnostics {
                        Some(d) => d.compute(run),
                        None => run(),
                    };
                    #[cfg(not(feature = "page-trace"))]
                    let result = run();
                    worker.complete(result?)?
                }
                ScanWorkerProgress::Batch(batch) => {
                    let fields = batch.execute::<StructArray>(&mut ctx)?;
                    assert!(fields.all_valid(&mut ctx)?);
                    assert_eq!(fields.names().len(), output.len());
                    for (values, field) in output.iter_mut().zip(fields.iter_unmasked_fields()) {
                        let field = field.clone().execute::<PrimitiveArray>(&mut ctx)?;
                        assert!(field.all_valid(&mut ctx)?);
                        values.extend_from_slice(field.as_slice::<u64>());
                    }
                    if sample.first_ns == 0 && !output[0].is_empty() {
                        sample.first_ns = start.elapsed().as_nanos();
                    }
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {}
            }
            assert!(step < 9999, "scan stalled");
            let wave = io.issue_reads(None, usize::MAX);
            if wave.len() == 0 {
                #[cfg(feature = "page-trace")]
                if let Some(d) = &mut diagnostics {
                    d.end_wave();
                }
                continue;
            }
            let due = Instant::now() + trial.delay;
            if sample.waves == 0 {
                sample.first_wave = wave.len();
            }
            sample.waves += 1;
            sample.peak_reads = sample.peak_reads.max(wave.len());
            sample.sampled_bytes = sample.sampled_bytes.max(budget.total_bytes());
            for (read, _) in wave.as_slice() {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                else {
                    vortex_bail!("unexpected suffix after open")
                };
                sample
                    .ranges
                    .push(byte_offset..byte_offset + u64::from(len_bytes));
                sample.bytes += u64::from(len_bytes);
                #[cfg(feature = "page-trace")]
                if let Some(d) = &mut diagnostics {
                    d.dispatch(read.id.0, byte_offset..byte_offset + u64::from(len_bytes));
                }
                if let Some(trace) = &trace {
                    trace.lock().push(format!(
                        "{} dispatch {} {:?}",
                        start.elapsed().as_nanos(),
                        read.id.0,
                        read.read
                    ));
                }
            }
            if !trial.delay.is_zero() {
                thread::sleep(due.saturating_duration_since(Instant::now()));
            }
            for (read, ack) in wave {
                let id = read.id;
                let result = driver
                    .execute_read_sync(read)
                    .ok_or_else(|| vortex_err!("missing object"))?;
                ack.complete(result);
                #[cfg(feature = "page-trace")]
                if let Some(d) = &mut diagnostics {
                    d.completed(id.0);
                }
                if let Some(trace) = &trace {
                    trace
                        .lock()
                        .push(format!("{} complete {}", start.elapsed().as_nanos(), id.0));
                }
            }
            #[cfg(feature = "page-trace")]
            if let Some(d) = &mut diagnostics {
                d.end_wave();
            }
        }
        sample.wall_ns = start.elapsed().as_nanos();
        assert_eq!(worker.stats().morsels_offered_fused_reads, 0);
        assert_eq!(worker.stats().offered_filter_bytes, 0);
        drop(worker);
        assert!(scan.is_drained()?);
        assert!(!io.has_pending_io());
        drop(scan);
        drop(io);
        assert_eq!(budget.active_bytes(), 0);
        if let (Some(trace), Some(observations)) = (trace, observations) {
            let mut exact = Vec::new();
            let mut rejected = 0;
            let mut emitted = 0;
            for &event in observations.lock().iter() {
                match event {
                    EvidenceEvent::ScopeApplied {
                        live_before,
                        live_after,
                        ..
                    } => rejected += live_before - live_after,
                    EvidenceEvent::ExactEvaluated { rows, matches, .. } => {
                        exact.push((rows, matches))
                    }
                    EvidenceEvent::Output { rows } => emitted += rows,
                    _ => {}
                }
            }
            assert_eq!(emitted, output[0].len() as u64);
            if self.indexed && self.case == Case::BFirst && trial.first == First::B {
                let unit = self.scale as u64;
                assert_eq!(rejected, 16 * unit);
                assert_eq!(exact, [(6 * unit, 2 * unit)]);
            }
            if self.indexed && self.case == Case::Positive {
                assert_eq!(rejected, 0);
                assert!(exact.is_empty());
            }
            eprintln!(
                "domain={} {:?} indexed={} shared={} {:?} {:?}\n{}",
                trial.domain,
                self.case,
                self.indexed,
                trial.shared,
                trial.first,
                trial.policy,
                trace.lock().join("\n")
            );
        }
        assert_eq!(output, self.expected[..output.len()]);
        sample.rows = output[0].len();
        #[cfg(feature = "page-trace")]
        if let Some(d) = diagnostics {
            d.report(
                self.case,
                u64::try_from(trial.delay.as_nanos())?,
                sample.rows,
            );
        }
        sample.check_reads(self, trial, &pages);
        Ok(sample)
    }
}

impl Sample {
    fn check_reads(&mut self, fixture: &Fixture, trial: Trial, pages: &[Vec<Range<u64>>; 4]) {
        let overlaps =
            |read: &Range<u64>, page: &Range<u64>| read.start < page.end && page.start < read.end;
        let touched = |page| self.ranges.iter().any(|read| overlaps(read, page));
        for (col, locations) in pages.iter().enumerate() {
            for page in locations {
                let hits = self
                    .ranges
                    .iter()
                    .filter(|read| overlaps(read, page))
                    .count();
                self.hits[col] += hits;
                self.unique += usize::from(hits > 0);
            }
        }
        if fixture.indexed && fixture.case == Case::Positive {
            assert_eq!(&self.hits[..2], &[0, 0]);
            return;
        }
        let first = usize::from(trial.first == First::B);
        assert!(
            pages[first]
                .iter()
                .any(|page| overlaps(&self.ranges[0], page)),
            "wrong first dispatch: {:?} {:?} {:?}",
            fixture.case,
            trial.first,
            self.ranges
        );
        assert!(
            self.ranges[..self.first_wave]
                .iter()
                .all(|read| pages[1 - first].iter().all(|page| !overlaps(read, page)))
        );
        if !fixture.indexed {
            assert!(pages[0].iter().all(touched));
            return;
        }
        match fixture.case {
            Case::BFirst => {
                assert!(touched(&pages[1][1]));
                assert_eq!(touched(&pages[0][1]), trial.shared);
                assert_eq!(touched(&pages[0][2]), trial.first == First::A);
            }
            Case::AFirst => {
                assert!(touched(&pages[0][1]));
                assert_eq!(touched(&pages[0][2]), trial.shared);
                assert_eq!(touched(&pages[1][0]), trial.first == First::B);
            }
            Case::Positive => {}
        }
    }

    pub fn report(&self, fixture: &Fixture, trial: Trial) {
        let [a, b, row, rate] = self.hits;
        println!(
            "acquisition,{},{:?},{},{},{},{:?},{:?},{},{},{},{},{},{},{a},{b},{row},{rate},{},{},{},{},{}",
            trial.domain,
            fixture.case,
            fixture.scale,
            trial.shared,
            fixture.indexed,
            trial.first,
            trial.policy,
            trial.delay.as_millis(),
            trial.observe,
            self.rows,
            self.ranges.len(),
            self.bytes,
            self.waves,
            self.unique,
            self.peak_reads,
            self.sampled_bytes,
            self.first_ns,
            self.wall_ns
        );
    }
}

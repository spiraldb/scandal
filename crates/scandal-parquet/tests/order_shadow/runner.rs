//! A1's serialized host model. A value dictionary is resident at the host.
//! Independent cold reads within a single dispatch share one deadline.

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use scandal::SegmentBudget;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler};
use scandal::kernel::LateMaterializationMode;
use scandal::morsel::ConjunctEwmaTable;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::Plan;
use scandal_parquet::pages::trim_thread_local_page_caches;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::fixture::{Fixture, Stream};
use super::selection::label;

#[derive(Default)]
pub(super) struct Sample {
    rows: usize,
    reads: usize,
    cold_bytes: u64,
    waves: usize,
    dict_hits: usize,
    dispatch: Vec<usize>,
    first_ns: u128,
    wall_ns: u128,
}

impl Sample {
    pub fn check(&self, order: &[usize], stream: Stream) {
        if stream == Stream::Overlap {
            // Both predicates consume the same pages. The dispatch trace
            // cannot distinguish which predicate evaluated first.
            assert_eq!(self.dispatch, [0]);
            assert_eq!(self.waves, 2);
            return;
        }
        assert_eq!(self.dispatch.first(), order.first());
        // Repeated reads of the same field (dictionary, sparse pages, or
        // projected A) do not represent extra predicate evaluations.
        let mut unique = Vec::new();
        for &i in &self.dispatch {
            if !unique.contains(&i) {
                unique.push(i);
            }
        }
        let mut remaining = order.iter();
        assert!(
            unique
                .iter()
                .all(|i| remaining.any(|candidate| candidate == i)),
            "order {order:?} dispatch {:?}",
            self.dispatch
        );
        assert_eq!(self.dict_hits, usize::from(stream.width() >= 3));
    }

    pub fn csv(&self) -> String {
        format!(
            "{},{},{},{},{},{},{},{}",
            self.rows,
            self.reads,
            self.cold_bytes,
            self.waves,
            self.dict_hits,
            label(&self.dispatch),
            self.first_ns,
            self.wall_ns
        )
    }
}

impl Fixture {
    pub fn scan(
        &self,
        request: ScanRequest,
        history: Option<Arc<ConjunctEwmaTable>>,
        delay: Duration,
    ) -> VortexResult<Sample> {
        let group = self.file.metadata().row_group(0);
        let width = group.num_columns() - 2;
        let chunks = &group.columns()[..width];
        let budget = SegmentBudget::new(64 << 20);
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(io.register(self.spec.clone()), self.bytes.clone());
        // Cloning the file would share ZoneAnswerCache across arms.
        // Reopen from identical resident bytes outside the timed interval.
        let file = Self::open(&self.spec, &self.bytes)?;
        let plan = Arc::new(Plan::Lazy(Arc::new(file)));
        let options =
            ScanOptions::new().with_late_materialization_mode(LateMaterializationMode::AlwaysLate);
        let mut output = vec![Vec::new(); self.answer.len()];
        let mut sample = Sample::default();
        trim_thread_local_page_caches();
        let start = Instant::now();
        let mut builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
                .with_options(options);
        if let Some(history) = history {
            builder = builder.with_ewma(history);
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut ctx = scan.session().create_execution_ctx();
        for step in 0..10_000 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute_with(&mut ctx)?)?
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
                continue;
            }
            let due = Instant::now() + delay;
            let payload = group.column(width).byte_range().0;
            let projecting = wave.as_slice().iter().any(|(r,_)| {
                matches!(r.read, ByteRead::Range { byte_offset, .. } if byte_offset >= payload)
            });
            let mut cold = false;
            for (read, _) in wave.as_slice() {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                else {
                    vortex_bail!("unexpected suffix after open")
                };
                let end = byte_offset + u64::from(len_bytes);
                let mut resident = false;
                for (i, chunk) in chunks.iter().enumerate() {
                    let (offset, size) = chunk.byte_range();
                    if offset < end && byte_offset < offset + size {
                        // Ignore projection-only reads of A alongside row and rate.
                        if !projecting {
                            sample.dispatch.push(i);
                        }
                        resident = chunk.dictionary_page_offset().is_some()
                            && byte_offset == offset
                            && end == u64::try_from(chunk.data_page_offset())?;
                    }
                }
                if resident {
                    sample.dict_hits += 1;
                } else {
                    cold = true;
                    sample.reads += 1;
                    sample.cold_bytes += u64::from(len_bytes);
                }
            }
            if cold {
                sample.waves += 1;
                thread::sleep(due.saturating_duration_since(Instant::now()));
            }
            for (read, ack) in wave {
                ack.complete(
                    driver
                        .execute_read_sync(read)
                        .ok_or_else(|| vortex_err!("missing object"))?,
                );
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
        assert_eq!(output, self.answer);
        sample.rows = output[0].len();
        Ok(sample)
    }
}

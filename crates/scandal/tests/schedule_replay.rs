// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Replay a single schedule with
//! `SCANDAL_SCHEDULE_SEED=17 cargo +ohm test -p scandal --test schedule_replay`.
//! For a longer campaign set `SCANDAL_SCHEDULE_START=50 SCANDAL_SCHEDULE_COUNT=10000`.
//! A single seed overrides both campaign settings.

use std::collections::VecDeque;
use std::env;
use std::sync::Arc;

use scandal::compile::EvidenceEvaluator;
use scandal::io::{
    ByteRead, CoalesceConfig, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler,
    ObjectIdentity, ObjectSpec, PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColMask, DecodeCx, FieldId, FieldMask, FieldMaskOps, FieldSource, LeafNode, Plan, ReadBuffers,
    RowSet, col, lit, lt,
};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const CHUNK: u8 = 31;
const ROWS: u8 = 8 * CHUNK;
static BYTE: DType = DType::Primitive(PType::U8, Nullability::NonNullable);

/// SplitMix64 keeps the choice stream stable across library upgrades, including for seed zero.
struct Schedule(u64);

impl Schedule {
    fn choose(&mut self, count: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::from((z ^ (z >> 31)).to_le_bytes()[0]) % count
    }
}

/// The only source of values is the range returned by the scheduler.
#[derive(Debug)]
struct Page(ReadTarget);

impl LeafNode for Page {
    fn row_count(&self) -> u64 {
        u64::from(CHUNK)
    }

    fn dtype(&self) -> &DType {
        &BYTE
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.0,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let mut values = Vec::new();
        if !rows.is_empty() {
            let bytes = bufs
                .get(&self.0)
                .ok_or_else(|| vortex_err!("missing page {:?}", self.0))?
                .as_host();
            assert_eq!(bytes.len(), usize::from(CHUNK));
            for run in rows.to_runs_vec() {
                let start =
                    usize::try_from(run.start).map_err(|_| vortex_err!("invalid row start"))?;
                let end = usize::try_from(run.end).map_err(|_| vortex_err!("invalid row end"))?;
                values.extend_from_slice(&bytes.as_slice()[start..end]);
            }
        }
        Ok(PrimitiveArray::from_iter(values).into_array())
    }
}

#[derive(Debug)]
struct Chunk {
    dtype: DType,
    pages: [Arc<Plan>; 2],
}

impl FieldSource for Chunk {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.pages[i])))
            .collect())
    }
}

fn table(scheduler: &IoScheduler, coalesce: u64) -> Arc<Plan> {
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("memory://schedule"),
        8,
        Some(CoalesceConfig::new(0, coalesce)),
        Some(2 * u64::from(ROWS)),
    ));
    let dtype = DType::struct_(
        [("score", BYTE.clone()), ("id", BYTE.clone())],
        Nullability::NonNullable,
    );
    let children = (0..ROWS)
        .step_by(usize::from(CHUNK))
        .map(|base| {
            let pages = [0, ROWS].map(|column| {
                let offset = u64::from(column) + u64::from(base);
                let target = ReadTarget::new(object, ByteRead::range(offset, u32::from(CHUNK)));
                Arc::new(Plan::Leaf(Arc::new(Page(target))))
            });
            Arc::new(Plan::Struct {
                row_count: u64::from(CHUNK),
                fields: Arc::new(Chunk {
                    dtype: dtype.clone(),
                    pages,
                }),
            })
        })
        .collect();
    Plan::from_partitions(dtype, children)
}

/// Record only the tail of a stalled schedule. Format it only on failure,
/// including when an assertion inside the engine unwinds through replay.
struct Trace {
    seed: u64,
    cancel: bool,
    events: VecDeque<(char, usize)>,
    passed: bool,
}

impl Trace {
    fn record(&mut self, action: char, index: usize) {
        if self.events.len() == 32 {
            self.events.pop_front();
        }
        self.events.push_back((action, index));
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        if !self.passed {
            eprintln!(
                "SCANDAL_SCHEDULE_SEED={} cancel={} tail (W worker, R reads taken, C completion index, X cancel with pending reads) {:?}",
                self.seed, self.cancel, self.events
            );
        }
    }
}

fn replay(seed: u64, cancel: bool) -> VortexResult<()> {
    let mut trace = Trace {
        seed,
        cancel,
        events: VecDeque::with_capacity(32),
        passed: false,
    };
    let mut schedule = Schedule(seed);
    let concurrency = 1 + schedule.choose(5);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(0, concurrency), None));
    let plan = table(&scheduler, [31, 93, 496][schedule.choose(3)]);
    let workers = 1 + schedule.choose(4);
    let order = [ScanOrder::RowOrdered, ScanOrder::Unordered][schedule.choose(2)];

    // A permutation of the scores gives exact empty, singleton, half, all-but-one,
    // and full masks. The scalar oracle never sees a Plan, RowSet or Vortex array.
    let threshold = [0, 1, ROWS / 2, ROWS - 1, ROWS][usize::from((seed % 5).to_le_bytes()[0])];
    let mut scores: Vec<_> = (0..ROWS).collect();
    for i in (1..scores.len()).rev() {
        scores.swap(i, schedule.choose(i + 1));
    }
    let expected: Vec<_> = (0..ROWS)
        .filter(|&id| scores[usize::from(id)] < threshold)
        .collect();
    let storage = ByteBuffer::from(scores.into_iter().chain(0..ROWS).collect::<Vec<_>>());

    let predicate = lt(col("score"), lit(threshold)).bind(plan.dtype())?;
    let projection = ColMask::from_indices(vec![FieldId(1)]);
    let request = ScanRequest::project_columns(plan.dtype(), Some(predicate), projection)?;
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), order)?
        .with_options(ScanOptions::new().with_expected_workers(workers))
        .start();
    let mut active: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
    let mut pending = Vec::new();
    let mut actual = Vec::new();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut completed = 0;
    let mut late = 0;
    // Hold back the first completion while workers advance a few more steps.
    // Even a single coalesced read must arrive after cancellation.
    let mut delay = seed % 4;

    // Interleave submissions, delayed completions and worker steps. Keep pending
    // reads in launch order so a nonzero completion index overtakes older work.
    for _ in 0..4096 {
        let taken = scheduler.take_reads(1 + schedule.choose(3), &mut pending);
        if taken > 0 {
            trace.record('R', taken);
        }
        assert!(pending.len() <= concurrency);
        if cancel && !scan.is_cancelled() && !pending.is_empty() {
            assert!(!active.is_empty());
            if delay == 0 {
                trace.record('X', pending.len());
                scan.cancel();
                assert!(!scan.has_unclaimed_work());
                for worker in &mut active {
                    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
                }
                active.clear();
            } else {
                delay -= 1;
            }
        }
        if (!cancel || scan.is_cancelled())
            && !pending.is_empty()
            && (active.is_empty() || schedule.choose(3) == 0)
        {
            let index = schedule.choose(pending.len());
            trace.record('C', index);
            let read = pending.remove(index);
            let ByteRead::Range {
                byte_offset: offset,
                ..
            } = read.read
            else {
                vortex_bail!("unexpected suffix read");
            };
            let start = usize::try_from(offset).map_err(|_| vortex_err!("invalid offset"))?;
            let bytes = storage.slice(start..start + read.read.len());
            scheduler.complete(
                read.id,
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
            );
            completed += 1;
            if scan.is_cancelled() {
                late += 1;
            }
            continue;
        }
        if active.is_empty() {
            assert!(completed > 0);
            assert_eq!(scheduler.in_flight_reads(), 0);
            assert_eq!(scheduler.in_flight_bytes(), 0);
            if cancel {
                assert!(late > 0);
                assert!(actual.is_empty());
                assert!(matches!(scan.worker().step()?, ScanWorkerProgress::Done));
                trace.passed = true;
                return Ok(());
            }
            if order == ScanOrder::Unordered {
                actual.sort_unstable();
            }
            assert_eq!(actual, expected, "order={order:?}, workers={workers}");
            trace.passed = true;
            return Ok(());
        }
        let index = schedule.choose(active.len());
        trace.record('W', index);
        match active[index].step()? {
            ScanWorkerProgress::Compute(work) => {
                active[index].complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let ids = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(ids.as_slice::<u8>());
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => {
                active.swap_remove(index);
            }
        }
    }
    vortex_bail!(
        "step budget exhausted with {} workers, {} pending reads, {} emitted rows",
        active.len(),
        pending.len(),
        actual.len()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setting(name: &str) -> VortexResult<Option<u64>> {
        match env::var(name) {
            Ok(value) => value
                .parse()
                .map(Some)
                .map_err(|_| vortex_err!("invalid {name}={value}")),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(err) => vortex_bail!("could not read {name}: {err}"),
        }
    }

    fn seeds() -> VortexResult<std::ops::RangeInclusive<u64>> {
        if let Some(seed) = setting("SCANDAL_SCHEDULE_SEED")? {
            return Ok(seed..=seed);
        }
        let start = setting("SCANDAL_SCHEDULE_START")?.unwrap_or(0);
        let count = setting("SCANDAL_SCHEDULE_COUNT")?.unwrap_or(50);
        let end = count
            .checked_sub(1)
            .and_then(|offset| start.checked_add(offset))
            .ok_or_else(|| vortex_err!("empty or overflowing schedule range"))?;
        Ok(start..=end)
    }

    #[test]
    fn scan_matches_scalar_oracle_across_schedules() -> VortexResult<()> {
        for seed in seeds()? {
            replay(seed, false)?;
        }
        Ok(())
    }

    #[test]
    fn cancellation_drains_late_completions() -> VortexResult<()> {
        for seed in seeds()? {
            replay(seed, true)?;
        }
        Ok(())
    }
}

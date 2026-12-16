//! Probes and merges behind one stepping interface, so the host schedules
//! them like a scan worker: same reads, faults, budget and wakes.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "validated cases hold at most 1024 rows and 16 keys"
)]

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::Waiter;
use scandal::io::IoScheduler;
use scandal::kernel::{NullsOrder, SortDirection, SortOrder, ZoneKeySpan};
use scandal::operator::merge::{DuplicateKeyPolicy, Merge, MergeKey, MergeProgress};
use scandal::operator::probe::{
    KeySchema, MatchMode, RandomProbe, RandomProbeProgress, RandomProbeWave, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress,
};
use scandal::operator::{ComputeResult, ComputeWork};
use scandal::plan::{ColumnSelection, FieldOrdinal, Plan};
use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use super::super::layout::{self, scalar};
use super::super::operation::row;
use super::super::oracle::key_cmp;
use super::super::{Case, Check, Finding, KeyOrder, Kind, Node, Operator, Probe, Type, Value};
use super::{Host, Observed, State, Worker};

impl Host<'_> {
    /// One step of the case's probe or merge, the only actor.
    pub(super) fn poll_op(&mut self, id: usize) -> Check<Observed> {
        let actor = self.actors.get_mut(&id).expect("enabled actor");
        let Worker::Op(op) = &mut actor.worker else {
            unreachable!("polled a scan worker")
        };
        let progress = match op.step() {
            Ok(p) => p,
            Err(error) => return Ok(self.failed(id, error)),
        };
        if self.stopped() && !matches!(progress, Progress::Done) {
            return Err(Finding::new(
                Kind::Engine,
                "operator continued after an error",
            ));
        }
        Ok(match progress {
            Progress::Compute(work) if self.case.schedule.offload => self.issue_compute(id, work),
            Progress::Compute(work) => {
                let Worker::Op(op) = &mut self.actors.get_mut(&id).expect("live issuer").worker
                else {
                    unreachable!()
                };
                match op.complete(work.execute_with(&mut self.ctx)) {
                    Ok(()) => Observed::Ok,
                    Err(error) => self.failed(id, error),
                }
            }
            Progress::Input => Observed::Input,
            Progress::Yield => Observed::Yield,
            Progress::Blocked(wait) => {
                let p = self.next_park;
                self.next_park += 1;
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                actor.state = State::Register(p, wait);
                Observed::Blocked(p)
            }
            Progress::Done => {
                self.actors.remove(&id);
                Observed::Done
            }
            Progress::Rows(batch, tags) => {
                let mut rows = layout::decode(batch, self.case, &mut self.ctx)?;
                let len = rows.len();
                if let Some((tags, found)) = tags {
                    self.found.extend(found);
                    if tags.len() != len || !tags.is_sorted() {
                        let detail = format!("{len} rows with request tags {tags:?}");
                        return Err(Finding::new(Kind::Engine, detail));
                    }
                    for (row, tag) in rows.iter_mut().zip(tags) {
                        row.values.insert(0, Some(Value::I32(tag as i32)));
                    }
                }
                self.output.extend(rows);
                Observed::Batch(len)
            }
            Progress::Copy(run, range) => {
                let start: usize = run_rows(self.case)[..run].iter().sum();
                let rows = range.clone().map(|r| row(self.case, start + r as usize));
                self.output.extend(rows);
                Observed::Copied((range.end - range.start) as usize)
            }
        })
    }
}

pub(super) enum Progress {
    Compute(ComputeWork),
    /// Rows, with each row's global request and each request's found bit
    /// for a random probe.
    Rows(ArrayRef, Option<(Vec<usize>, Vec<bool>)>),
    /// Copy these physical rows of merge run `.0`.
    Copy(usize, Range<u64>),
    Input,
    Yield,
    Blocked(Waiter),
    Done,
}

/// A probe or merge. On `NeedInput` it pushes its next key wave, or
/// finishes input after the last, and reports `Input`.
pub(super) trait Operated {
    fn step(&mut self) -> VortexResult<Progress>;
    fn complete(&mut self, result: ComputeResult) -> VortexResult<()>;
}

/// The probe or merge key for a validated case value.
trait Key: MergeKey {
    fn of(v: &Value) -> Self {
        Self::from_scalar(&scalar(v)).expect("validated key type")
    }
}
impl<K: MergeKey> Key for K {}

/// The arms every operator's progress shares.
macro_rules! common {
    ($p:ident, $step:expr, $($arm:tt)*) => {
        Ok(match $step {
            $p::Compute(work) => Progress::Compute(work),
            $p::Yield => Progress::Yield,
            $p::Blocked(w) => Progress::Blocked(w),
            $p::Done => Progress::Done,
            $($arm)*
        })
    };
}

/// Key waves still to push, then `None` once input has finished.
struct Sorted<K: Key>(SortedProbe<K>, VecDeque<Vec<K>>);

impl<K: Key> Operated for Sorted<K> {
    fn step(&mut self) -> VortexResult<Progress> {
        common!(SortedProbeProgress, self.0.step()?,
            SortedProbeProgress::Batch(b) => Progress::Rows(b, None),
            SortedProbeProgress::NeedInput => {
                match self.1.pop_front() {
                    Some(wave) => self.0.push_input(&wave)?,
                    None => self.0.finish_input(),
                }
                Progress::Input
            }
        )
    }

    fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        self.0.complete(result)
    }
}

/// Waves to push, and the first global request of the next answer: waves
/// are answered in push order, one batch each.
struct Random(RandomProbe, VecDeque<RandomProbeWave>, usize);

impl Operated for Random {
    fn step(&mut self) -> VortexResult<Progress> {
        common!(RandomProbeProgress, self.0.step()?,
            RandomProbeProgress::Batch(b) => {
                let start = self.2;
                self.2 += b.wave_len;
                let tags = b.request_indices.iter().map(|&r| start + r as usize);
                let found = (0..b.wave_len).map(|r| b.found.value(r)).collect();
                Progress::Rows(b.batch, Some((tags.collect(), found)))
            }
            RandomProbeProgress::NeedInput => {
                match self.1.pop_front() {
                    Some(wave) => self.0.push_input(wave)?,
                    None => self.0.finish_input(),
                }
                Progress::Input
            }
        )
    }

    fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        self.0.complete(result)
    }
}

impl<K: Key> Operated for Merge<K> {
    fn step(&mut self) -> VortexResult<Progress> {
        common!(MergeProgress, Merge::step(self)?,
            MergeProgress::Batch(b) => Progress::Rows(b, None),
            MergeProgress::PassthroughZone { source_idx, source_row_range, .. } => {
                Progress::Copy(source_idx, source_row_range)
            }
        )
    }

    fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        Merge::complete(self, result)
    }
}

fn sort_order(o: KeyOrder) -> SortOrder {
    SortOrder {
        direction: [SortDirection::Ascending, SortDirection::Descending][usize::from(o.descending)],
        nulls: [NullsOrder::Last, NullsOrder::First][usize::from(o.nulls_first)],
        null_eq: false,
        nan_eq: o.nan_eq,
    }
}

/// The physical rows of each merge run, or of the whole probed plan.
fn run_rows(c: &Case) -> Vec<usize> {
    match (&c.plan, &c.operator) {
        (Node::Partitions(parts), Some(Operator::Merge { .. })) => {
            parts.iter().map(Node::rows).collect()
        }
        (plan, _) => vec![plan.rows()],
    }
}

/// Exact spans of run `run`'s physical key cells over `zones` equal
/// zones, in sort order (`ZoneKeySpan`), or `None` for no spans.
fn spans<K: Key>(
    c: &Case,
    run: usize,
    column: usize,
    order: KeyOrder,
    zones: usize,
) -> Option<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
    let parts = run_rows(c);
    let start: usize = parts[..run].iter().sum();
    let len = parts[run];
    let ends = (1..=zones).map(|z| len * z / zones.max(1));
    let mut first = 0;
    let mut spans = vec![];
    for end in ends {
        let rows = std::mem::replace(&mut first, end)..end;
        if rows.is_empty() {
            continue;
        }
        let cells = &c.columns[column].values[start + rows.start..start + rows.end];
        let keys = || cells.iter().flatten();
        let cmp = |a: &&Value, b: &&Value| key_cmp(order, Some(a), Some(b));
        let span = match (keys().min_by(cmp), keys().max_by(cmp)) {
            (Some(min), Some(max)) => ZoneKeySpan::Bounded {
                min: K::of(min),
                max: K::of(max),
                has_nulls: cells.iter().any(Option::is_none),
            },
            _ => ZoneKeySpan::NullOnly,
        };
        spans.push((rows.start as u64..rows.end as u64, span));
    }
    (zones > 0).then_some(spans)
}

fn typed<K: Key>(
    c: &Case,
    op: &Operator,
    runs: Vec<Arc<Plan>>,
    mask: ColumnSelection,
    io: Arc<IoScheduler>,
) -> VortexResult<Box<dyn Operated>> {
    Ok(match *op {
        Operator::Probe {
            kind,
            column,
            order,
            ref keys,
            wave,
        } => {
            let plan = Arc::clone(&runs[0]);
            match kind {
                Probe::Sorted { exclude, ordered } => {
                    let mode = [
                        SortedProbeOrderMode::Unordered,
                        SortedProbeOrderMode::KeyOrdered,
                    ][usize::from(ordered)];
                    let matching = [MatchMode::Include, MatchMode::Exclude][usize::from(exclude)];
                    let col = FieldOrdinal(column + 1);
                    let probe = SortedProbe::builder(plan, col, mask, sort_order(order), mode, io)
                        .with_match_mode(matching)
                        .with_max_wave_keys(wave)
                        .start()?;
                    let keys: Vec<_> = keys.iter().map(K::of).collect();
                    Box::new(Sorted(
                        probe,
                        keys.chunks(wave).map(<[K]>::to_vec).collect(),
                    ))
                }
                Probe::Keys { .. } | Probe::Rows => {
                    let mut probe = RandomProbe::builder(plan, mask, io);
                    if let Probe::Keys { primary } = kind {
                        let order = primary.then(|| sort_order(order));
                        probe = probe.with_key_schema(KeySchema {
                            key_cols: vec![FieldOrdinal(column + 1)],
                            primary_sort: order,
                        });
                    }
                    let waves = keys.chunks(wave).map(|chunk| match kind {
                        Probe::Rows => {
                            RandomProbeWave::from_global_row_ids(chunk.iter().map(|v| match v {
                                Value::I32(x) => *x as u64,
                                _ => unreachable!("validated row ids"),
                            }))
                        }
                        _ => RandomProbeWave::from_scalar_keys(chunk.iter().map(scalar)),
                    });
                    Box::new(Random(probe.start()?, waves.collect(), 0))
                }
            }
        }
        Operator::Merge {
            column,
            order,
            newest,
            zones,
        } => {
            let policy = [
                DuplicateKeyPolicy::KeepAll,
                DuplicateKeyPolicy::LastWriteWins,
            ][usize::from(newest)];
            let runs = (runs.into_iter().enumerate())
                .map(|(i, p)| (p, spans::<K>(c, i, column, order, zones)))
                .collect();
            let col = FieldOrdinal(column + 1);
            Box::new(Merge::<K>::open_runs(
                runs,
                col,
                mask,
                sort_order(order),
                policy,
                io,
            )?)
        }
    })
}

/// Open the case's operator over its runs (one plan for a probe).
pub(super) fn open(
    c: &Case,
    op: &Operator,
    runs: Vec<Arc<Plan>>,
    io: Arc<IoScheduler>,
) -> Check<Box<dyn Operated>> {
    let mask = [FieldOrdinal(0)].into_iter();
    let mask = ColumnSelection::from_indices(
        mask.chain(c.projection.iter().map(|&i| FieldOrdinal(i + 1)))
            .collect(),
    );
    let column = match op {
        Operator::Probe { column, .. } | Operator::Merge { column, .. } => *column,
    };
    match c.columns[column].ty {
        Type::I32 => typed::<i32>(c, op, runs, mask, io),
        Type::F64 => typed::<f64>(c, op, runs, mask, io),
        Type::Utf8 => typed::<String>(c, op, runs, mask, io),
    }
    .map_err(|error| Finding::new(Kind::Engine, error.to_string()))
}

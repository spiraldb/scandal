// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! A single immutable object holding every page. Leaves know only a byte
//! range, a field type and a row count. Lazy nodes read a footer to open.

mod address;
mod codec;
mod nodes;
mod writer;

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::io::PhysicalReadResult;
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanRequest};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, Emit, FieldOrdinal, IntegerSum,
    NumericalAggregateOpts, Plan, SumWidth, TotalOrderFloatExtremum, TotalOrderFloatOpts, col,
    pack,
};
use scandal::split::{Splitter, SplitterProgress};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::evidence::Evidence;
use super::{
    Budget, Case, Direction, IntSum, Materialization, Measure, Node, Operator, Output, Type, Value,
};
use address::row_address;
pub(super) use codec::answer;
#[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(unused_imports))]
pub(super) use codec::scalar;
use codec::{INDEX, dtype, name, value};
use writer::Writer;

pub(super) struct Engine {
    pub evidence: Evidence,
    pub io: Arc<IoScheduler>,
    pub storage: ByteBuffer,
    pub object: ObjectId,
    /// Root row range, live estimate and plan of each scan still to run.
    pub pending: VecDeque<(Range<u64>, u64, Arc<Plan>)>,
    /// Every scan of one pass, to run the case again on the same scheduler.
    pub scans: VecDeque<(Range<u64>, u64, Arc<Plan>)>,
    pub aggregates: Vec<AggRequest>,
    /// The scheduler's byte window and the host accountant behind its budget.
    pub window: usize,
    pub meter: Option<Arc<Meter>>,
    /// Planning failed for memory, so no scan runs.
    pub unplanned: Option<String>,
    #[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(dead_code))]
    /// The plan of each merge run, or the whole plan.
    pub runs: Vec<Arc<Plan>>,
    launch: Launch,
}

/// A host memory pool with a hard ceiling. Counts refusals, so an error is
/// attributable to memory pressure.
#[derive(Debug, Default)]
pub struct Meter {
    pub ceiling: usize,
    pub used: AtomicUsize,
    pub refused: AtomicUsize,
}

impl HostMemoryAccountant for Meter {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|&n| n <= self.ceiling)
            })
            .map(drop)
            .map_err(|used| {
                self.refused.fetch_add(1, Ordering::AcqRel);
                vortex_err!("host memory: {used} + {bytes} exceeds {}", self.ceiling)
            })
    }

    fn shrink(&self, bytes: usize) {
        let before = self.used.fetch_sub(bytes, Ordering::AcqRel);
        assert!(before >= bytes, "accountant released {bytes} of {before}");
    }
}

/// Everything but the plan, shared by every split of one case.
struct Launch {
    request: ScanRequest,
    order: ScanOrder,
    options: ScanOptions,
    limit: Option<usize>,
    partials: Option<usize>,
}

impl Engine {
    pub fn refusals(&self) -> usize {
        let meter = self.meter.as_ref();
        meter.map_or(0, |m| m.refused.load(Ordering::Acquire))
    }

    /// A split's row addresses continue from its first root row.
    pub fn start(&self, plan: Arc<Plan>, first_row: u64) -> VortexResult<Scan> {
        let l = &self.launch;
        let mut options = l.options.clone();
        options.row_idx_offset = first_row;
        let mut builder =
            Scan::builder_with_scheduler(plan, l.request.clone(), Arc::clone(&self.io), l.order)?
                .with_options(options);
        if let Some(limit) = l.limit {
            builder = builder.with_row_limit(limit as u64);
        }
        match l.partials.and_then(NonZeroUsize::new) {
            Some(rows) => builder.start_partials(rows),
            None => Ok(builder.start()),
        }
    }

    /// Planning is not part of the explored schedule: serve the splitter's
    /// footer reads immediately, in issue order.
    fn split(&self, root: Arc<Plan>, target: usize) -> VortexResult<Vec<scandal::split::Split>> {
        let mut splitter = Splitter::builder(root, target)
            .with_scheduler(Arc::clone(&self.io))
            .with_request(self.launch.request.clone())
            .start()?;
        let mut idle = false;
        for _ in 0..1024 {
            if let SplitterProgress::Done(splits) = splitter.step()? {
                return Ok(splits);
            }
            let mut reads = Vec::new();
            // A refused read settles at dispatch. Step once more to see it.
            if self.io.take_reads(64, &mut reads) == 0 && std::mem::replace(&mut idle, true) {
                vortex_bail!("splitter blocked without I/O");
            }
            idle &= reads.is_empty();
            for read in reads {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                else {
                    vortex_bail!("unexpected suffix read");
                };
                let start = usize::try_from(byte_offset)?;
                let bytes = self
                    .storage
                    .slice(start..start + usize::try_from(len_bytes)?);
                self.io.complete(
                    read.id,
                    Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
                );
            }
        }
        vortex_bail!("splitter did not finish")
    }
}

fn output_dtype(c: &Case) -> DType {
    let index = if c.address {
        DType::Primitive(PType::U64, Nullability::NonNullable)
    } else {
        INDEX
    };
    let ordinal = c.ordinal.then(|| ("id".to_owned(), index));
    let columns = c
        .projection
        .iter()
        .map(|&i| (name(i), dtype(Some(c.columns[i].ty))));
    let (names, types): (Vec<_>, Vec<_>) = ordinal.into_iter().chain(columns).unzip();
    DType::struct_(names.into_iter().zip(types), Nullability::NonNullable)
}

pub(super) fn build(c: &Case) -> VortexResult<Engine> {
    let (window, meter) = match c.budget {
        Budget::Unlimited => (0, None),
        Budget::Bytes(n) => (
            n,
            Some(Arc::new(Meter {
                ceiling: n,
                ..Meter::default()
            })),
        ),
    };
    let budget = meter
        .clone()
        .map(|m| SegmentBudget::new(m.ceiling).with_accountant(m));
    let io = Arc::new(IoScheduler::new(IoLimits::new(window, c.reads), budget));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("memory://generated"),
        c.reads,
        (c.merge > 0).then(|| CoalesceConfig::new(0, c.merge as u64)),
        None,
    ));
    let fields = [("id".to_owned(), INDEX)].into_iter().chain(
        c.columns
            .iter()
            .enumerate()
            .map(|(i, col)| (name(i), dtype(Some(col.ty)))),
    );
    let dtype = DType::struct_(fields, Nullability::NonNullable);
    let evidence = Evidence::new(c);
    let mut writer = Writer {
        evidence: &evidence,
        case: c,
        dtype: dtype.clone(),
        object,
        bytes: Vec::new(),
    };
    let runs = match (&c.operator, &c.plan) {
        (Some(Operator::Merge { .. }), Node::Partitions(parts)) => {
            let mut start = 0;
            let mut runs = vec![];
            for part in parts {
                runs.push(writer.plan(part, start)?);
                start += part.rows();
            }
            runs
        }
        _ => vec![writer.plan(&c.plan, 0)?],
    };
    let root = match runs.as_slice() {
        [only] => Arc::clone(only),
        _ => Plan::try_from_partitions(dtype.clone(), runs.clone())?,
    };
    let predicate = evidence.filter(c).bind(&dtype)?;
    let mask = c.ordinal.then_some(FieldOrdinal(0)).into_iter();
    let mask = mask
        .chain(c.projection.iter().map(|&i| FieldOrdinal(i + 1)))
        .collect::<Vec<_>>();
    let (request, aggregates) = match &c.aggregate {
        None => {
            let request = if c.address {
                let address = c.ordinal.then(|| ("id".to_owned(), row_address()));
                let columns = c.projection.iter().map(|&i| (name(i), col(name(i))));
                let fields = address.into_iter().chain(columns);
                let project = pack(fields, Nullability::NonNullable).bind(&dtype)?;
                ScanRequest::new(Some(predicate), Emit::Project(project))
            } else {
                ScanRequest::project_columns(
                    &dtype,
                    Some(predicate),
                    ColumnSelection::from_indices(mask),
                )?
            };
            let expected = output_dtype(c);
            let actual = request.expected_output_dtype();
            if actual.as_ref() != Some(&expected) {
                vortex_bail!("compiled schema {actual:?}, expected {expected}");
            }
            (request, vec![])
        }
        Some(a) => {
            let opts = if a.skip_nans {
                NumericalAggregateOpts::skip_nans()
            } else {
                NumericalAggregateOpts::include_nans()
            };
            let requests = a
                .measures
                .iter()
                .map(|&m| {
                    let field = |c: usize| FieldOrdinal(c + 1);
                    match m {
                        Measure::CountStar => Ok(AggRequest::row_count()),
                        Measure::Count(i) => {
                            AggRequest::top_field(&dtype, field(i), Count.bind(opts))
                        }
                        Measure::Min(i) | Measure::Max(i)
                            if a.total_order && c.columns[i].ty == Type::F64 =>
                        {
                            let is_max = matches!(m, Measure::Max(_));
                            let opts = TotalOrderFloatOpts {
                                is_max,
                                is_f32: false,
                            };
                            let f = TotalOrderFloatExtremum.bind(opts);
                            AggRequest::top_field(&dtype, field(i), f)
                        }
                        Measure::Min(i) => AggRequest::top_field(&dtype, field(i), Min.bind(opts)),
                        Measure::Max(i) => AggRequest::top_field(&dtype, field(i), Max.bind(opts)),
                        Measure::Sum(i) => {
                            let f = match (c.columns[i].ty, a.int_sum) {
                                (Type::I32, IntSum::Wrapping) => {
                                    IntegerSum.bind(SumWidth::Wrapping)
                                }
                                (Type::I32, IntSum::Wide) => IntegerSum.bind(SumWidth::Wide),
                                _ => SumV2.bind(opts),
                            };
                            AggRequest::top_field(&dtype, field(i), f)
                        }
                    }
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let filter = a.filtered.then_some(predicate);
            let mut request = ScanRequest::new(filter, Emit::scalar_aggregate(requests.clone()));
            if a.reorderable {
                request = request.with_reorderable_aggregates(|_| true);
            }
            (request, requests)
        }
    };
    let order = match c.direction {
        Direction::Forward => ScanOrder::RowOrdered,
        Direction::Reverse => ScanOrder::ReverseRowOrdered,
        Direction::Unordered => ScanOrder::Unordered,
    };
    let mode = match c.materialization {
        Materialization::Adaptive => LateMaterializationMode::Adaptive,
        Materialization::Eager => LateMaterializationMode::AlwaysFuseSingleRtt,
        Materialization::Late => LateMaterializationMode::AlwaysLate,
    };
    let mut engine = Engine {
        io,
        storage: ByteBuffer::from(writer.bytes),
        evidence,
        object,
        pending: VecDeque::new(),
        scans: VecDeque::new(),
        aggregates,
        window,
        meter,
        unplanned: None,
        runs,
        launch: Launch {
            request,
            order,
            options: ScanOptions::new()
                .with_expected_workers(c.workers)
                .with_late_materialization_mode(mode),
            limit: c.limit,
            partials: c.aggregate.as_ref().and_then(|a| a.partials),
        },
    };
    let n = c.rows() as u64;
    engine.scans = match c.split {
        None => [(0..n, n, root)].into(),
        Some(target) => match engine.split(root, target) {
            Ok(splits) => splits
                .into_iter()
                .map(|s| (s.root_row_range, s.estimated_live_rows, s.plan))
                .collect(),
            // A refused host allocation may fail planning with a clear error.
            Err(error) if engine.refusals() > 0 => {
                engine.unplanned = Some(error.to_string());
                VecDeque::new()
            }
            Err(error) => return Err(error),
        },
    };
    engine.pending = engine.scans.clone();
    Ok(engine)
}

pub(super) fn decode(
    batch: ArrayRef,
    c: &Case,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<Output>> {
    let expected = output_dtype(c);
    if batch.dtype() != &expected {
        vortex_bail!("batch schema {}, expected {expected}", batch.dtype());
    }
    let len = batch.len();
    let fields = batch.execute::<StructArray>(ctx)?;
    let columns: Vec<_> = (0..fields.struct_fields().nfields())
        .map(|i| fields.unmasked_field(i).clone())
        .collect();
    let mut output = Vec::with_capacity(len);
    for row in 0..len {
        let mut values = columns
            .iter()
            .map(|a| a.execute_scalar(row, ctx).map(|s| value(&s)))
            .collect::<VortexResult<Vec<_>>>()?;
        let ordinal = match c.ordinal.then(|| values.remove(0)) {
            Some(Some(Value::I32(x))) => Some(x as u32),
            None => None,
            Some(other) => vortex_bail!("ordinal {other:?}"),
        };
        output.push(Output { ordinal, values });
    }
    Ok(output)
}

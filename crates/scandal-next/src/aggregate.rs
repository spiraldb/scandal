//! Scalar partials over flat i64 columns. Only whole, visible zones may contribute.

use std::sync::Arc;

use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use vortex_array::arrays::{DecimalArray, PrimitiveArray};
use vortex_array::dtype::{DType, DecimalDType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::{Conditions, ZoneTable};
use crate::evidence::Visit;
use crate::fields::{Path, resolve};
use crate::known::{Fact, Known};
use crate::plan::{Evidence, Plan};
use crate::scan::{Config, Query, Scan, Shared};

/// Attained extrema and an unrounded, unwrapped sum of the non-null values.
/// None means unavailable. A null count equal to the zone length proves SQL NULL.
#[derive(Clone, Copy, Debug, Default)]
pub struct ExactI64 {
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub sum: Option<i128>,
}

/// Arguments are root field ordinals. Rows is COUNT(*), Count is COUNT(column).
#[derive(Clone, Copy, Debug)]
pub enum Measure {
    Rows,
    Count(usize),
    Min(usize),
    Max(usize),
    Sum(usize),
}

impl Scan {
    /// Each batch contains one row of partials in request order. Merge counts and
    /// wide sums by addition and extrema by min/max, ignoring NULL. Start with
    /// zero counts and NULL for the others, including when no batches arrive.
    pub fn aggregate(
        plan: Arc<Plan>, conditions: Arc<Conditions>, mut measures: Vec<Measure>, config: Config,
    ) -> VortexResult<Self> {
        vortex_ensure!(!measures.is_empty(), "expected at least one measure");
        vortex_ensure!(!conditions.iter().any(|c| c.is_dynamic()), "cannot recheck aggregates");
        let mut projection = vec![];
        for measure in &mut measures {
            let Some(field) = measure.field() else { continue };
            let path = Path::from(FieldOrdinal(field));
            let dtype = resolve(&plan.dtype, &path)?.0;
            vortex_ensure!(matches!(dtype, DType::Primitive(PType::I64, _)), "expected i64 aggregate input");
            if matches!(measure, Measure::Count(_)) && !dtype.is_nullable() {
                *measure = Measure::Rows;
                continue;
            }
            if !projection.contains(&path) {
                projection.push(path);
            }
        }
        let query = Query { conditions, projection, ordered: false, limit: None };
        let mut scan = Self::open(plan, query, config)?;
        scan.0.output_names = (0..measures.len()).map(|i| format!("m{i}")).collect();
        scan.0.measures = measures;
        Ok(scan)
    }
}

impl Measure {
    fn field(self) -> Option<usize> {
        match self {
            Self::Rows => None,
            Self::Count(i) | Self::Min(i) | Self::Max(i) | Self::Sum(i) => Some(i),
        }
    }

    fn merge(self, left: i128, right: i128) -> i128 {
        match self {
            Self::Min(_) => left.min(right),
            Self::Max(_) => left.max(right),
            _ => left + right,
        }
    }

    fn array(self, value: Option<i128>) -> ArrayRef {
        match self {
            Self::Count(_) | Self::Rows => PrimitiveArray::from_iter([value.unwrap_or(0) as u64]).into_array(),
            Self::Sum(_) => DecimalArray::from_option_iter([value], DecimalDType::new(39, 0)).into_array(),
            _ => PrimitiveArray::from_option_iter([value.map(|v| v as i64)]).into_array(),
        }
    }
}

impl Visit {
    /// Use struct evidence already here, including a cell just read for the
    /// filter. Never issue a read solely for a possible answer.
    pub(crate) fn answers(&self, known: &mut Known, shared: &Shared) {
        let mut whole = known.candidates.clone();
        for condition in shared.conditions.iter() {
            whole = whole.difference(&known.open(condition.id()));
        }
        if whole.is_empty() {
            return;
        }
        for &column in &shared.projected {
            let path = &shared.columns[column].path;
            for evidence in &self.plan.evidence {
                let Evidence::Zones(get) = evidence else { continue };
                let Some(cell) = get(path) else { continue };
                let slot = self.slot(&cell.erase(), shared);
                if !slot.is_done() { continue }
                let Ok(table) = slot.typed::<ZoneTable>() else { continue };
                let mut start = 0;
                for (i, &end) in table.row_ends().iter().enumerate() {
                    if end > self.plan.rows { break }
                    let from = std::mem::replace(&mut start, end);
                    let zone = self.base + from..self.base + end;
                    if zone.is_empty() || !RowSet::from_range(zone.clone()).difference(&whole).is_empty() { continue }
                    let Some((nulls, exact)) = table.i64_stats(i) else { continue };
                    let len = end - from;
                    if nulls.is_some_and(|n| n > len) { continue }
                    for (slot, measure) in shared.on_column(column) {
                        let answer = match measure {
                            Measure::Count(_) => nulls.map(|n| i128::from(len - n)),
                            _ if nulls == Some(len) => None,
                            Measure::Min(_) => exact.min.map(i128::from),
                            Measure::Max(_) => exact.max.map(i128::from),
                            Measure::Sum(_) => exact.sum,
                            Measure::Rows => unreachable!(),
                        };
                        if answer.is_some() || nulls == Some(len) {
                            known.answer(slot, zone.clone(), answer);
                        }
                    }
                }
            }
        }
        known.partials.sort_unstable_by_key(|&(at, ..)| at);
    }
}

impl Shared {
    fn on_column(&self, column: usize) -> impl Iterator<Item = (usize, Measure)> {
        let field = self.columns[column].path[0].0;
        self.measures.iter().copied().enumerate().filter(move |(_, m)| m.field() == Some(field))
    }

    pub(crate) fn residual(&self, known: &Known, column: usize) -> RowSet {
        self.on_column(column).fold(RowSet::default(), |rows, (i, _)| rows.union(&known.lacking(&Fact::Answered(i))))
    }

    pub(crate) fn reduce(
        &self, known: &Known, mut decode: impl FnMut(usize, &RowSet, &mut ExecutionCtx) -> VortexResult<ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<ArrayRef>> {
        let mut values = vec![None; self.measures.len()];
        let mut add = |i: usize, value: i128| {
            values[i] = Some(values[i].map_or(value, |old| self.measures[i].merge(old, value)));
        };
        for &(_, slot, value) in &known.partials { add(slot, value) }
        for &column in &self.projected {
            let rows = self.residual(known, column);
            if rows.is_empty() { continue }
            let array = decode(column, &rows, ctx)?.execute::<PrimitiveArray>(ctx)?;
            let valid = array.validity()?.execute_mask(array.len(), ctx)?;
            for (i, measure) in self.on_column(column) {
                let residual = known.lacking(&Fact::Answered(i));
                if residual.is_empty() { continue }
                let mask = rows.subset_positional_mask(&residual);
                for ((&value, valid), keep) in array.as_slice::<i64>().iter().zip(valid.iter()).zip(mask.iter()) {
                    if valid && keep {
                        add(i, if matches!(measure, Measure::Count(_)) { 1 } else { i128::from(value) });
                    }
                }
            }
        }
        Ok(self.measures.iter().zip(values).map(|(&m, value)| match m {
            Measure::Rows => m.array(Some(known.candidates.len().into())),
            _ => m.array(value),
        }).collect())
    }
}

//! Scalar partials over flat i64 columns. Only whole, visible zones may contribute.

use std::sync::Arc;

use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use vortex_array::arrays::{DecimalArray, PrimitiveArray};
use vortex_array::expr::BoundExpression;
use vortex_array::dtype::{DType, DecimalDType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::ZoneTable;
use crate::fields::Fields;
use crate::region::{Fact, Region, Rows};
use crate::plan::Plan;
use crate::scan::{Config, Query, Scan, Shared, Wanted};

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
        plan: Arc<Plan>, filter: Option<BoundExpression>, measures: Vec<Measure>, config: Config,
    ) -> VortexResult<Self> {
        vortex_ensure!(!measures.is_empty(), "expected at least one measure");
        let query = Query { rows: None, filter, emit: crate::fields::Path::project(plan.dtype(), vec![])?, ordered: false, wanted: Wanted::All };
        Self::open_with_measures(plan, query, config, measures)
    }
}

impl Measure {
    /// Replace the root ordinal with the physical column used by every later stage.
    pub(crate) fn bind(&mut self, fields: &mut Fields) -> VortexResult<()> {
        let count = matches!(self, Self::Count(_));
        let (Self::Count(index) | Self::Min(index) | Self::Max(index) | Self::Sum(index)) = self else { return Ok(()) };
        let field = fields.get(&[FieldOrdinal(*index)])?;
        vortex_ensure!(matches!(field.dtype, DType::Primitive(PType::I64, _)), "expected i64 aggregate input");
        if !field.dtype.is_nullable() && count {
            *self = Self::Rows;
        } else {
            *index = fields.column(&field);
        }
        Ok(())
    }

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

impl Shared {
    /// Only whole zones of visible rows already proven to pass the filter.
    pub(crate) fn answers(&self, live: &mut Rows, base: u64, column: usize, table: &ZoneTable) {
        let mut start = 0;
        for (i, &end) in table.row_ends().iter().enumerate() {
            let from = std::mem::replace(&mut start, end);
            let zone = base + from..base + end;
            let len = end - from;
            if len == 0 || live.count(zone.clone()) != len || !live.visible(zone.clone())
                || self.query.conditions.iter().any(|c| live.lacks(zone.clone(), &Fact::Holds(c.id()))) { continue }
            let Some((nulls, exact)) = table.i64_stats(i) else { continue };
            for (slot, measure) in self.on_column(column) {
                let answer = match measure {
                    Measure::Count(_) => nulls.map(|n| i128::from(len - n)),
                    _ if nulls == Some(len) => None,
                    Measure::Min(_) => exact.min.map(i128::from),
                    Measure::Max(_) => exact.max.map(i128::from),
                    Measure::Sum(_) => exact.sum,
                    Measure::Rows => unreachable!(),
                };
                if answer.is_some() || nulls == Some(len) {
                    live.answer(slot, zone.clone(), answer);
                }
            }
        }
    }

    fn on_column(&self, column: usize) -> impl Iterator<Item = (usize, Measure)> {
        self.query.measures.iter().copied().enumerate().filter(move |(_, m)| m.field() == Some(column))
    }

    pub(crate) fn residual(&self, known: &Rows, column: usize) -> RowSet {
        self.on_column(column).fold(RowSet::default(), |rows, (i, _)| rows.union(&known.residual(i)))
    }

    pub(crate) fn reduce(&self, region: &mut Region, count: u64, ctx: &mut ExecutionCtx) -> VortexResult<Vec<ArrayRef>> {
        let mut values = vec![None; self.query.measures.len()];
        let mut add = |i: usize, value: i128| {
            values[i] = Some(values[i].map_or(value, |old| self.query.measures[i].merge(old, value)));
        };
        for (slot, value) in region.rows().partials() { add(slot, value) }
        for column in 0..self.query.projected {
            let rows = self.residual(region.rows(), column);
            if rows.is_empty() { continue }
            let array = region.value(column, &rows, false, ctx)?.execute::<PrimitiveArray>(ctx)?;
            let valid = array.validity()?.execute_mask(array.len(), ctx)?;
            for (i, measure) in self.on_column(column) {
                let residual = region.rows().residual(i);
                if residual.is_empty() { continue }
                let mask = rows.subset_positional_mask(&residual);
                for ((&value, valid), keep) in array.as_slice::<i64>().iter().zip(valid.iter()).zip(mask.iter()) {
                    if valid && keep {
                        add(i, if matches!(measure, Measure::Count(_)) { 1 } else { i128::from(value) });
                    }
                }
            }
        }
        Ok(self.query.measures.iter().zip(values).map(|(&m, value)| match m {
            Measure::Rows => m.array(Some(count.into())),
            _ => m.array(value),
        }).collect())
    }
}

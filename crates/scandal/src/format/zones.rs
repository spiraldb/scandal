//! Per-zone aggregates a format answers at plan time, as a zone table: one array per question,
//! one row per zone, so engine rules evaluate every zone at once.

use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::MetadataRequest;

/// A file's answers to per-zone aggregate requests over one column: a zone table with one row
/// per zone, zones in file order.
#[derive(Clone, Debug, Default)]
pub struct ZoneAnswers {
    /// Rows in each zone; together the zones cover the column's rows.
    pub zone_row_counts: Buffer<u64>,
    /// One array per request, in request order, each `zone_row_counts.len()` long and typed as the request's
    /// [`MetadataRequest::return_dtype`] made nullable (an all-null bool column for a request with no
    /// result over its input). A zone is null where metadata cannot prove its result.
    /// Exact aggregate results and inclusive bounds occupy distinct [`MetadataRequest`] slots.
    pub columns: Vec<ArrayRef>,
}

impl ZoneAnswers {
    /// Whether this table has the requested shape and partitions a known physical extent.
    /// Zone starts are implicit prefix sums, so consuming exactly the extent with positive
    /// lengths establishes contiguous coverage.
    #[must_use]
    pub fn covers(&self, requests: &[MetadataRequest], physical_rows: u64) -> bool {
        if self.columns.len() != requests.len() {
            return false;
        }
        for (column, request) in self.columns.iter().zip(requests) {
            let dtype = match request.return_dtype() {
                Some(dtype) => dtype.as_nullable(),
                None => {
                    if !column.is_empty()
                        && !column.validity().is_ok_and(|v| v.definitely_all_null())
                    {
                        return false;
                    }
                    DType::Bool(Nullability::Nullable)
                }
            };
            if column.len() != self.zone_count() || column.dtype() != &dtype {
                return false;
            }
        }
        self.zone_row_counts
            .iter()
            .try_fold(physical_rows, |remaining, &rows| {
                if rows == 0 {
                    return None;
                }
                remaining.checked_sub(rows)
            })
            == Some(0)
    }

    /// The number of zones.
    #[must_use]
    pub fn zone_count(&self) -> usize {
        self.zone_row_counts.len()
    }

    /// Each zone's row range within the column, in file order.
    pub fn row_ranges(&self) -> impl Iterator<Item = Range<u64>> + '_ {
        self.zone_row_counts.iter().scan(0_u64, |start, &rows| {
            let range = *start..start.saturating_add(rows);
            *start = range.end;
            Some(range)
        })
    }

    /// The answers to count request `request` (such as `NullCount`), `None` per unproven zone.
    /// A column that is not a count (a request with no result over its input) proves nothing.
    pub fn counts(&self, request: usize, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<u64>>> {
        let column = self.column(request)?;
        if !matches!(column.dtype(), DType::Primitive(PType::U64, _)) {
            return Ok(vec![None; column.len()]);
        }
        let mask = column.validity()?.execute_mask(column.len(), ctx)?;
        let values = column.clone().execute::<PrimitiveArray>(ctx)?;
        Ok(values
            .as_slice::<u64>()
            .iter()
            .enumerate()
            .map(|(zone, &count)| mask.value(zone).then_some(count))
            .collect())
    }

    /// The answer column of request `request`.
    pub fn column(&self, request: usize) -> VortexResult<&ArrayRef> {
        match self.columns.get(request) {
            Some(column) if column.len() == self.zone_row_counts.len() => Ok(column),
            Some(column) => vortex_bail!(
                "zone answer {request} has {} rows for {} zones",
                column.len(),
                self.zone_row_counts.len()
            ),
            None => vortex_bail!("no zone answer for request {request}"),
        }
    }
}

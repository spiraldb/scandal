//! Per-zone aggregates a format answers at plan time, as a zone table: one array per question,
//! one row per zone, so engine rules evaluate every zone at once.

use std::ops::Range;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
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
    /// The zones are finer than the format's default scan unit (Parquet pages rather than row
    /// groups), so an ordered scan relying on them must ask for
    /// [`OrderedScanRequirement::fine_zones`](super::OrderedScanRequirement::fine_zones).
    pub fine: bool,
}

impl ZoneAnswers {
    /// Whether this table has the requested shape and partitions a known physical extent.
    /// Zone starts are implicit prefix sums, so consuming exactly the extent with positive
    /// lengths establishes contiguous coverage. Check each source before concatenating.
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

    /// The answers of sources scanned one after another, as one table: their zones in order,
    /// fine if every part is. `None` for no parts.
    pub fn concat(parts: Vec<Self>) -> VortexResult<Option<Self>> {
        let Some(first) = parts.first() else {
            return Ok(None);
        };
        if let [_] = parts.as_slice() {
            return Ok(parts.into_iter().next());
        }
        let width = first.columns.len();
        if parts.iter().any(|part| part.columns.len() != width) {
            vortex_bail!("zone answers to concatenate answer different requests");
        }
        let fine = parts.iter().all(|part| part.fine);
        let zone_row_counts: Buffer<u64> = parts
            .iter()
            .flat_map(|part| part.zone_row_counts.iter().copied())
            .collect();
        let columns = (0..width)
            .map(|request| {
                let chunks: Vec<ArrayRef> = parts
                    .iter()
                    .map(|part| part.columns[request].clone())
                    .collect();
                let dtype = chunks[0].dtype().clone();
                Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
            })
            .collect::<VortexResult<_>>()?;
        Ok(Some(Self {
            zone_row_counts,
            columns,
            fine,
        }))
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

    /// The answers to boolean request `request` (such as `IsSorted`), `None` per unproven zone.
    pub fn flags(&self, request: usize, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<bool>>> {
        let column = self.column(request)?;
        if !matches!(column.dtype(), DType::Bool(_)) {
            return Ok(vec![None; column.len()]);
        }
        let mask = column.validity()?.execute_mask(column.len(), ctx)?;
        let bits = column.clone().execute::<BoolArray>(ctx)?.to_bit_buffer();
        Ok((0..column.len())
            .map(|zone| mask.value(zone).then(|| bits.value(zone)))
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

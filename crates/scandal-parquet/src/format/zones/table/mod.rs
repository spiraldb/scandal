//! A Parquet column's zone statistics as a zone table: one Arrow column per statistic, one row
//! per zone, read from the page index (or row-group statistics) in one pass per column.
//!
//! The columns carry exactly what [`ZoneStats::from_raw_bounds`](scandal::compile::ZoneStats)
//! followed by [`known_counts`](super::known_counts) would hold zone by zone, so the answers built
//! from them equal the scalar [`FileZones::answer`](scandal::format::FileZones::answer) ones.

use std::sync::Arc;

use arrow_array::types::{Float16Type, Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray};
use arrow_schema::{DataType, Field};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::schema::types::ColumnDescriptor;
use scandal::format::ZoneAnswers;
use scandal::plan::{AggRequest, FieldId, IsSortedDescending, ValueBound};
use vortex_array::aggregate_fn::fns::is_sorted::IsSorted;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use self::floats::sanitize_floats;
use super::super::ParquetFileMetadata;
use crate::ParquetStatsExtractor;

/// One column's zones as columns. Bounds are sanitized: `NaN` bounds dropped, float zeros
/// widened, and an inexact byte-array upper bound equal to its lower bound dropped.
pub(super) struct ZoneTable {
    rows: Vec<u64>,
    /// Lower bound per zone, null where unproven.
    lower: ArrowArrayRef,
    /// Upper bound per zone, null where unproven.
    upper: ArrowArrayRef,
    /// Both bounds are present and exact (the zone's true min and max).
    exact: Vec<bool>,
    null_counts: Vec<Option<u64>>,
    nan_counts: Vec<Option<u64>>,
    /// Rows inside the zone are declared sorted: `Some(true)` descending.
    sorted_descending: Vec<Option<bool>>,
    fine: bool,
    /// The bounds' Arrow field, nullable.
    field: Field,
    /// The column's type in the file.
    dtype: DType,
}

/// Zone statistics as the converter reads them, before sanitizing.
struct RawZones {
    rows: Vec<u64>,
    mins: ArrowArrayRef,
    maxes: ArrowArrayRef,
    /// The format allows reading this zone's bounds (sound column order, not deprecated, not a
    /// null page).
    bounds_allowed: Vec<bool>,
    /// The writer marks the bounds exact (not truncated).
    exact: Vec<bool>,
    null_counts: Vec<Option<u64>>,
    nan_counts: Vec<Option<u64>>,
    sorted_descending: Vec<Option<bool>>,
}

/// What a single leaf column needs to read its statistics.
struct Leaf<'a> {
    index: usize,
    descr: &'a ColumnDescriptor,
    converter: StatisticsConverter<'a>,
    order_sound: bool,
}

impl ParquetFileMetadata {
    /// Column `col`'s zone table at the grain [`column_zones`](Self::column_zones) picks, or
    /// `None` when the column needs the scalar path (no row groups, nested, unconvertible).
    /// With `bounds_suffice` (see [`ZoneTable::bounds_suffice`]) pages qualify though their
    /// bounds may be truncated, as byte-array page bounds always may be.
    pub(super) fn zone_table(
        &self,
        col: FieldId,
        finest: bool,
        bounds_suffice: bool,
    ) -> Option<ZoneTable> {
        let num_rgs = self.metadata().num_row_groups();
        if num_rgs == 0 {
            return None;
        }
        let dtype = self.column_dtype(col)?;
        if !finest && num_rgs > 1 {
            return ZoneTable::new(self.raw_row_group_zones(col, false)?, false, dtype);
        }
        self.single_leaf(col)?;
        if let Some(raw) = self.raw_page_zones(col) {
            let table = ZoneTable::new(raw, true, dtype.clone())?;
            if table.describes_every_zone(bounds_suffice) {
                return Some(table);
            }
        }
        ZoneTable::new(self.raw_row_group_zones(col, true)?, false, dtype)
    }

    /// The statistics reader of `col`'s only leaf, when it is flat.
    fn leaf(&self, col: FieldId) -> Option<Leaf<'_>> {
        let metadata = self.metadata();
        let leaves = self.schema_map().leaf_range(col)?;
        if leaves.len() != 1 {
            return None;
        }
        let index = leaves.start;
        let schema = metadata.file_metadata().schema_descr();
        let descr = schema.columns().get(index)?.as_ref();
        if descr.max_rep_level() > 0 {
            return None;
        }
        let field = self
            .schema_map()
            .arrow_schema()
            .fields()
            .get(col.0)?
            .as_ref();
        let converter = StatisticsConverter::from_column_index(index, field, schema)
            .ok()?
            .with_missing_null_counts_as_zero(false)
            .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));
        let order_sound = ParquetStatsExtractor::is_column_order_sound(
            descr,
            Some(metadata.file_metadata().column_order(index)),
        );
        Some(Leaf {
            index,
            descr,
            converter,
            order_sound,
        })
    }

    /// Every non-empty page of every non-empty row group, or `None` unless each such row group
    /// has a column and offset index that agree.
    fn raw_page_zones(&self, col: FieldId) -> Option<RawZones> {
        let metadata = self.metadata();
        let page_index = metadata.page_index()?;
        let leaf = self.leaf(col)?;
        let leaf_index = leaf.index;
        let mut row_groups = Vec::new();
        let mut page_rows = Vec::new();
        let mut null_pages = Vec::new();
        let mut sorted_descending = Vec::new();
        for rg in 0..metadata.num_row_groups() {
            let rg_rows = u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0);
            if rg_rows == 0 {
                continue;
            }
            let column_index = page_index.column_index(rg, leaf_index)?;
            let offset_index = page_index.offset_index(rg, leaf_index)?;
            let ranges = ParquetStatsExtractor::compute_page_row_ranges(offset_index, rg_rows)?;
            let num_pages = usize::try_from(column_index.num_pages()).unwrap_or(0);
            if num_pages == 0 || num_pages != ranges.len() {
                return None;
            }
            let sorted = self.declared_sort(rg, leaf_index);
            for (page, range) in ranges.iter().enumerate() {
                sorted_descending.push(sorted);
                page_rows.push(range.end.saturating_sub(range.start));
                null_pages.push(column_index.is_null_page(page));
            }
            row_groups.push(rg);
        }
        let converter = &leaf.converter;
        let index = page_index.as_ref();
        let mins = converter.data_page_mins(index, row_groups.iter()).ok()?;
        let maxes = converter.data_page_maxes(index, row_groups.iter()).ok()?;
        let null_counts = converter
            .data_page_null_counts(index, row_groups.iter())
            .ok()?;
        let nan_counts = converter
            .data_page_nan_counts(index, row_groups.iter())
            .ok()?;
        let pages = page_rows.len();
        if [mins.len(), maxes.len(), null_counts.len(), nan_counts.len()] != [pages; 4] {
            return None;
        }
        let float = is_float_leaf(leaf.descr);
        let raw = RawZones {
            bounds_allowed: null_pages
                .iter()
                .map(|&null| leaf.order_sound && !null)
                .collect(),
            exact: vec![is_untruncated(leaf.descr); pages],
            null_counts: (0..pages)
                .map(|p| {
                    if null_pages[p] {
                        Some(page_rows[p])
                    } else {
                        null_counts.is_valid(p).then(|| null_counts.value(p))
                    }
                })
                .collect(),
            nan_counts: (0..pages)
                .map(|p| {
                    if float {
                        nan_counts.is_valid(p).then(|| nan_counts.value(p))
                    } else {
                        Some(0)
                    }
                })
                .collect(),
            rows: page_rows,
            sorted_descending,
            mins,
            maxes,
        };
        let raw = raw.non_empty()?;
        (!raw.rows.is_empty()).then_some(raw)
    }

    /// One zone per non-empty row group; `with_sort` reports each row group's declared order.
    fn raw_row_group_zones(&self, col: FieldId, with_sort: bool) -> Option<RawZones> {
        let metadata = self.metadata();
        let leaf = self.leaf(col)?;
        let converter = &leaf.converter;
        let rgs = metadata.row_groups();
        let mins = converter.row_group_mins(rgs.iter()).ok()?;
        let maxes = converter.row_group_maxes(rgs.iter()).ok()?;
        let min_exact = converter.row_group_is_min_value_exact(rgs.iter()).ok()?;
        let max_exact = converter.row_group_is_max_value_exact(rgs.iter()).ok()?;
        let null_counts = converter.row_group_null_counts(rgs.iter()).ok()?;
        let nan_counts = converter.row_group_nan_counts(rgs.iter()).ok()?;
        let n = rgs.len();
        if [mins.len(), maxes.len(), null_counts.len(), nan_counts.len()] != [n; 4] {
            return None;
        }
        let flag = |a: &BooleanArray, i: usize| i < a.len() && a.is_valid(i) && a.value(i);
        let count = |a: &arrow_array::UInt64Array, i: usize| a.is_valid(i).then(|| a.value(i));
        let float = is_float_leaf(leaf.descr);
        let raw = RawZones {
            rows: rgs
                .iter()
                .map(|rg| u64::try_from(rg.num_rows()).unwrap_or(0))
                .collect(),
            bounds_allowed: rgs
                .iter()
                .map(|rg| {
                    let deprecated = rg
                        .column(leaf.index)
                        .statistics()
                        .is_some_and(|s| s.is_min_max_deprecated());
                    leaf.order_sound && !deprecated
                })
                .collect(),
            exact: (0..n)
                .map(|i| flag(&min_exact, i) && flag(&max_exact, i))
                .collect(),
            null_counts: (0..n).map(|i| count(&null_counts, i)).collect(),
            nan_counts: (0..n)
                .map(|i| {
                    if float {
                        count(&nan_counts, i)
                    } else {
                        Some(0)
                    }
                })
                .collect(),
            sorted_descending: (0..n)
                .map(|rg| {
                    with_sort
                        .then(|| self.declared_sort(rg, leaf.index))
                        .flatten()
                })
                .collect(),
            mins,
            maxes,
        };
        raw.non_empty()
    }
}

impl RawZones {
    /// These zones without the empty ones.
    fn non_empty(self) -> Option<Self> {
        if self.rows.iter().all(|&rows| rows > 0) {
            return Some(self);
        }
        let keep: Vec<bool> = self.rows.iter().map(|&rows| rows > 0).collect();
        let predicate = BooleanArray::from(keep.clone());
        Some(Self {
            mins: arrow_select::filter::filter(&self.mins, &predicate).ok()?,
            maxes: arrow_select::filter::filter(&self.maxes, &predicate).ok()?,
            rows: pick(self.rows, &keep),
            bounds_allowed: pick(self.bounds_allowed, &keep),
            exact: pick(self.exact, &keep),
            null_counts: pick(self.null_counts, &keep),
            nan_counts: pick(self.nan_counts, &keep),
            sorted_descending: pick(self.sorted_descending, &keep),
        })
    }
}

impl ZoneTable {
    /// Sanitizes `raw` as [`ZoneStats::from_raw_bounds`](scandal::compile::ZoneStats) and
    /// [`known_counts`](super::known_counts) do, a whole column at a time.
    fn new(raw: RawZones, fine: bool, dtype: DType) -> Option<Self> {
        let RawZones {
            rows,
            mins,
            maxes,
            bounds_allowed,
            mut exact,
            mut null_counts,
            mut nan_counts,
            sorted_descending,
        } = raw;
        let zones = rows.len();
        let mut valid: Vec<bool> = (0..zones)
            .map(|z| bounds_allowed[z] && mins.is_valid(z) && maxes.is_valid(z))
            .collect();
        let float = matches!(
            mins.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        );
        let (lower, upper) = match mins.data_type() {
            DataType::Float16 => {
                sanitize_floats::<Float16Type>(&mins, &maxes, &mut valid, &mut exact)
            }
            DataType::Float32 => {
                sanitize_floats::<Float32Type>(&mins, &maxes, &mut valid, &mut exact)
            }
            DataType::Float64 => {
                sanitize_floats::<Float64Type>(&mins, &maxes, &mut valid, &mut exact)
            }
            _ => (mins, maxes),
        };
        for z in 0..zones {
            if !float {
                nan_counts[z].get_or_insert(0);
            }
            if !dtype.is_nullable() {
                null_counts[z].get_or_insert(0);
            }
            exact[z] &= valid[z] && (!float || nan_counts[z] == Some(0));
        }
        let invalid = BooleanArray::from(valid.iter().map(|&v| !v).collect::<Vec<_>>());
        let lower = arrow_select::nullif::nullif(&lower, &invalid).ok()?;
        // An inexact (truncated) byte-array max equal to its min is an unincremented prefix, not
        // an upper bound (`ZoneStats::upper_bound`).
        let drop_upper = if matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
            let same = arrow_ord::cmp::eq(&lower, &upper).ok()?;
            BooleanArray::from(
                (0..zones)
                    .map(|z| !valid[z] || (!exact[z] && same.is_valid(z) && same.value(z)))
                    .collect::<Vec<_>>(),
            )
        } else {
            invalid
        };
        let upper = arrow_select::nullif::nullif(&upper, &drop_upper).ok()?;
        let field = Field::new("bound", lower.data_type().clone(), true);
        Some(Self {
            rows,
            lower,
            upper,
            exact,
            null_counts,
            nan_counts,
            sorted_descending,
            fine,
            field,
            dtype,
        })
    }

    /// Whether `requests` read zone bounds only as bounds (`ValueBound`), besides null and `NaN`
    /// counts: a truncated bound still bounds its zone, so inexact zones answer them.
    pub(super) fn bounds_suffice(requests: &[AggRequest]) -> bool {
        requests.iter().all(|request| {
            request.func.is::<ValueBound>()
                || request.func.is::<NullCount>()
                || request.func.is::<NanCount>()
        })
    }

    /// Whether every zone is described completely (`describes` in the scalar path): a known
    /// null count, no `NaN`s, and both bounds unless every row is null, exact unless
    /// `bounds_suffice`.
    fn describes_every_zone(&self, bounds_suffice: bool) -> bool {
        let float = self.dtype.is_float();
        (0..self.rows.len()).all(|z| {
            let rows = self.rows[z];
            let Some(nulls) = self.null_counts[z].filter(|&nc| nc <= rows) else {
                return false;
            };
            if float && self.nan_counts[z] != Some(0) {
                return false;
            }
            nulls == rows
                || ((bounds_suffice || self.exact[z])
                    && self.lower.is_valid(z)
                    && self.upper.is_valid(z))
        })
    }

    /// Answers `requests` from the table; `None` at index `i` when request `i` needs the scalar
    /// path.
    pub(super) fn answer(
        &self,
        requests: &[AggRequest],
        session: &VortexSession,
    ) -> VortexResult<Vec<Option<ArrayRef>>> {
        requests
            .iter()
            .map(|request| self.answer_one(request, session))
            .collect()
    }

    fn answer_one(
        &self,
        request: &AggRequest,
        session: &VortexSession,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(return_dtype) = request.return_dtype().map(|dt| dt.as_nullable()) else {
            return Ok(None);
        };
        // As `FileZone::answer`: a declared order proves a zone sorted only when its nulls cannot
        // sit between values.
        let sorted = |descending: bool, strict: bool| -> ArrayRef {
            (0..self.rows.len())
                .map(|z| {
                    let nulls_placed = matches!(
                        self.null_counts[z],
                        Some(nc) if nc == 0 || nc == self.rows[z]
                    );
                    (!strict && nulls_placed && self.sorted_descending[z] == Some(descending))
                        .then_some(true)
                })
                .collect::<BoolArray>()
                .into_array()
        };
        let flags = if let Some(opts) = request.func.as_opt::<IsSorted>() {
            Some(sorted(false, opts.strict))
        } else {
            request
                .func
                .as_opt::<IsSortedDescending>()
                .map(|opts| sorted(true, opts.strict))
        };
        if let Some(flags) = flags {
            return Ok(Self::typed(flags, &return_dtype));
        }
        if let Some(opts) = request.func.as_opt::<ValueBound>() {
            let bounds = if opts.upper { &self.upper } else { &self.lower };
            return self.bounds(Arc::clone(bounds), &return_dtype, session);
        }
        // The rest mirror `AggRequest::try_satisfy_from_zone_stats`, which needs a plain column.
        let plain = request.pure_field_path().is_some()
            && request
                .input
                .as_ref()
                .is_some_and(|input| input.dtype() == &self.dtype);
        if !plain {
            return Ok(None);
        }
        if request.func.is::<NullCount>() {
            return Ok(Self::typed(self.counts(&self.null_counts), &return_dtype));
        }
        if request.func.is::<NanCount>() {
            return Ok(Self::typed(self.counts(&self.nan_counts), &return_dtype));
        }
        // Float extrema hinge on `NaN` options and zero signs: the scalar path settles them.
        let (is_min, is_max) = (request.func.is::<Min>(), request.func.is::<Max>());
        if (is_min || is_max) && !self.dtype.is_float() {
            let bounds = if is_min { &self.lower } else { &self.upper };
            let unproven = BooleanArray::from(
                (0..self.rows.len())
                    .map(|z| !self.exact[z] || self.null_counts[z] == Some(self.rows[z]))
                    .collect::<Vec<_>>(),
            );
            let exact =
                arrow_select::nullif::nullif(bounds, &unproven).map_err(|e| vortex_err!("{e}"))?;
            return self.bounds(exact, &return_dtype, session);
        }
        Ok(None)
    }

    /// `bounds` as a Vortex column of `return_dtype`, `None` when it does not convert.
    fn bounds(
        &self,
        bounds: ArrowArrayRef,
        return_dtype: &DType,
        session: &VortexSession,
    ) -> VortexResult<Option<ArrayRef>> {
        let Ok(column) =
            ParquetStatsExtractor::import_stat_bounds_array(bounds, &self.field, session)
        else {
            return Ok(None);
        };
        Ok(Self::typed(column, return_dtype))
    }

    /// `column` as `return_dtype`, `None` when it does not cast.
    fn typed(column: ArrayRef, return_dtype: &DType) -> Option<ArrayRef> {
        if column.dtype() == return_dtype {
            return Some(column);
        }
        column.cast(return_dtype.clone()).ok()
    }

    /// Counts as a nullable `u64` column, null where unknown or above the zone's rows.
    fn counts(&self, counts: &[Option<u64>]) -> ArrayRef {
        let proven = |z: usize| counts[z].filter(|&count| count <= self.rows[z]);
        let values: Buffer<u64> = (0..counts.len()).map(|z| proven(z).unwrap_or(0)).collect();
        let validity: Validity = (0..counts.len()).map(|z| proven(z).is_some()).collect();
        PrimitiveArray::new(values, validity).into_array()
    }

    /// The table's answers, `columns` in request order.
    pub(super) fn into_answers(self, columns: Vec<ArrayRef>) -> ZoneAnswers {
        ZoneAnswers {
            rows: self.rows.into_iter().collect(),
            columns,
            fine: self.fine,
        }
    }

    /// The zones are pages rather than row groups.
    pub(super) const fn fine(&self) -> bool {
        self.fine
    }

    /// Rows per zone, in file order.
    pub(super) fn rows(&self) -> &[u64] {
        &self.rows
    }
}

/// The `values` whose `keep` flag is set.
fn pick<T>(values: Vec<T>, keep: &[bool]) -> Vec<T> {
    values
        .into_iter()
        .zip(keep)
        .filter_map(|(value, &keep)| keep.then_some(value))
        .collect()
}

/// The leaf holds floats, whose statistics carry `NaN` counts.
fn is_float_leaf(descr: &ColumnDescriptor) -> bool {
    matches!(
        descr.physical_type(),
        PhysicalType::FLOAT | PhysicalType::DOUBLE
    ) || descr.logical_type_ref() == Some(&LogicalType::Float16)
}

/// Page-index bounds of this leaf are never truncated: the column index has no exactness flags,
/// and writers truncate only byte arrays.
fn is_untruncated(descr: &ColumnDescriptor) -> bool {
    matches!(
        descr.physical_type(),
        PhysicalType::BOOLEAN
            | PhysicalType::INT32
            | PhysicalType::INT64
            | PhysicalType::FLOAT
            | PhysicalType::DOUBLE
    ) && descr.logical_type_ref() != Some(&LogicalType::Float16)
}

mod floats;
#[cfg(test)]
mod tests;

//! Statistics as zone tables.

use std::any::Any;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray};
use arrow_schema::{DataType, Field};
use arrow_select::nullif::nullif;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::decode_column_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal::plan::FieldOrdinal;
use scandal_next::condition::{ZoneColumns, ZoneTable};
use scandal_next::plan::{Cell, Step};
use scandal_parquet::ParquetStatsExtractor;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use crate::chunk::Chunk;
use crate::footer::{Footer, taken};
use crate::pages::PageIndex;

type Arrow<T> = Result<T, parquet::errors::ParquetError>;

/// How to read the statistics of one leaf column.
struct Column<'a> {
    footer: &'a Footer,
    converter: StatisticsConverter<'a>,
    field: &'a Field,
    ordinal: FieldOrdinal,
    leaf: usize,
}

struct Bounds {
    min: ArrowArrayRef,
    max: ArrowArrayRef,
    max_exact: Mask,
}

impl<'a> Column<'a> {
    fn try_new(footer: &'a Footer, ordinal: FieldOrdinal) -> VortexResult<Option<Self>> {
        let leaves = footer.schema.leaf_range(ordinal).unwrap_or(0..0);
        let field = footer.schema.arrow_schema().field(ordinal.0).as_ref();
        if leaves.len() != 1 || field.data_type().is_nested() {
            return Ok(None);
        }
        let file = footer.metadata.file_metadata();
        let converter = StatisticsConverter::from_column_index(leaves.start, field, file.schema_descr())
            .map_err(|e| vortex_err!("{e}"))?
            .with_missing_null_counts_as_zero(false)
            .with_column_orders(file.column_orders().map(Vec::as_slice));
        Ok(Some(Self { footer, converter, field, ordinal, leaf: leaves.start }))
    }

    /// Whether the file orders values the way comparisons do.
    fn is_ordered(&self) -> bool {
        let file = self.footer.metadata.file_metadata();
        let column = file.schema_descr().column(self.leaf);
        ParquetStatsExtractor::is_column_order_sound(&column, Some(file.column_order(self.leaf)))
    }

    fn table(
        &self,
        row_ends: Arc<[u64]>,
        bounds: Option<Bounds>,
        unusable: impl Fn(usize) -> bool,
        null_count: ArrayRef,
        nan_count: Option<ArrayRef>,
    ) -> VortexResult<ZoneTable> {
        let dtype = self.footer.schema.vortex_dtype().as_struct_fields();
        let dtype = dtype.field_by_index(self.ordinal.0).ok_or_else(|| vortex_err!("no such field"))?;
        let mut columns =
            ZoneColumns { min: None, max: None, null_count: Some(null_count), nan_count, max_exact: Mask::new_false(row_ends.len()) };
        if let Some(Bounds { min, max, max_exact }) = bounds {
            // NaN is no bound, and a zone that says NaN on one side is wrong about the other too.
            let (lo, hi) = (nans(&min)?, nans(&max)?);
            let nan = |zone| [&lo, &hi].into_iter().flatten().any(|nans| nans.value(zone));
            let bad: BooleanArray = (0..row_ends.len()).map(|zone| Some(unusable(zone) || nan(zone))).collect();
            // A required column has no nulls, but a bound may be unknown.
            let field = self.field.clone().with_nullable(true);
            let import = |bound: ArrowArrayRef| {
                let bound = if bad.has_true() { nullif(&bound, &bad)? } else { bound };
                ParquetStatsExtractor::import_stat_bounds_array(bound, &field, &self.footer.session)
            };
            let (min, max) = (import(min)?, import(max)?);
            if min.dtype().eq_ignore_nullability(&dtype) {
                columns = ZoneColumns { min: Some(min), max: Some(max), max_exact, ..columns };
            }
        }
        ZoneTable::try_new(dtype, row_ends, columns, &mut self.footer.session.create_execution_ctx())
    }
}

fn nans(bound: &ArrowArrayRef) -> VortexResult<Option<BooleanArray>> {
    if !matches!(bound.data_type(), DataType::Float16 | DataType::Float32 | DataType::Float64) {
        return Ok(None);
    }
    let bound = arrow_cast::cast(bound, &DataType::Float64).map_err(|e| vortex_err!("{e}"))?;
    Ok(Some(bound.as_primitive::<Float64Type>().iter().map(|v| Some(v.is_some_and(f64::is_nan))).collect()))
}

fn exact(flags: &BooleanArray) -> Mask {
    Mask::from_iter(flags.iter().map(|flag| flag == Some(true)))
}

fn counts(counts: impl Iterator<Item = Option<u64>>) -> ArrayRef {
    PrimitiveArray::from_option_iter(counts).into_array()
}

/// One zone per row group that has rows. None for a nested column.
pub(crate) fn groups(footer: &Footer, field: FieldOrdinal, row_ends: Arc<[u64]>) -> VortexResult<Option<ZoneTable>> {
    let Some(column) = Column::try_new(footer, field)? else { return Ok(None) };
    let groups: Vec<_> = footer.metadata.row_groups().iter().filter(|group| group.num_rows() > 0).collect();
    let read = || -> Arrow<_> {
        let (of, all) = (&column.converter, || groups.iter().copied());
        let nulls = of.row_group_null_counts(all())?;
        let nans = of.row_group_nan_counts(all())?;
        if !column.is_ordered() {
            return Ok((nulls, nans, None));
        }
        let bounds = Bounds {
            min: of.row_group_mins(all())?,
            max: of.row_group_maxes(all())?,
            max_exact: exact(&of.row_group_is_max_value_exact(all())?),
        };
        Ok((nulls, nans, Some(bounds)))
    };
    let (nulls, nans, bounds) = read().map_err(|e| vortex_err!("{e}"))?;
    let deprecated =
        |zone: usize| groups[zone].column(column.leaf).statistics().is_none_or(|s| s.is_min_max_deprecated());
    let exact = groups.iter().all(|group| {
        group.column(column.leaf).statistics().is_some_and(|s| s.min_is_exact() && s.max_is_exact())
    });
    let table = column.table(row_ends, bounds, deprecated, counts(nulls.iter()), Some(counts(nans.iter())))?;
    Ok(Some(table.with_exact_bounds(exact)))
}

/// One zone per page. None if the chunk has no column index.
pub(crate) fn pages(
    chunk: &Arc<Chunk>,
    field: FieldOrdinal,
    index: &Cell<PageIndex>,
) -> VortexResult<Option<Cell<ZoneTable>>> {
    let Some(range) = chunk.meta().column_index_range() else { return Ok(None) };
    let owner = Arc::clone(chunk);
    let cell = Cell::read((index.clone(), chunk.footer.need(&range)?), move |(index, input)| {
        let bytes = taken(input);
        let physical = owner.meta().column_type();
        let zones = decode_column_index(&bytes, physical).map_err(|e| vortex_err!("{e}"))?;
        Ok(Step::Ready(page_table(&owner, field, zones, &index)?, bytes.len()))
    });
    Ok(Some(cell))
}

fn page_table(chunk: &Chunk, field: FieldOrdinal, zones: ColumnIndexMetaData, index: &PageIndex) -> VortexResult<ZoneTable> {
    let footer = &chunk.footer;
    let column = Column::try_new(footer, field)?.ok_or_else(|| vortex_err!("a nested column has no zones"))?;
    let n = index.row_ends.len();
    if zones.num_pages() as usize != n {
        return Err(vortex_err!("Parquet column index has {} pages, not {n}", zones.num_pages()));
    }
    let one = OneChunk { zones, offsets: index.offsets.clone(), at: (chunk.group, chunk.leaf) };
    let read = || -> Arrow<_> {
        let (of, group) = (&column.converter, [chunk.group]);
        let nulls = of.data_page_null_counts(&one, &group)?;
        let nans = of.data_page_nan_counts(&one, &group)?;
        if !column.is_ordered() {
            return Ok((nulls, nans, None));
        }
        // Writers truncate long values here without saying so.
        let whole = ParquetStatsExtractor::is_page_type_untruncated(chunk.meta().column_descr());
        let bounds = Bounds {
            min: of.data_page_mins(&one, &group)?,
            max: of.data_page_maxes(&one, &group)?,
            max_exact: Mask::new(n, whole),
        };
        Ok((nulls, nans, Some(bounds)))
    };
    let (nulls, nans, bounds) = read().map_err(|e| vortex_err!("{e}"))?;
    let start = |page: usize| page.checked_sub(1).map_or(0, |before| index.row_ends[before]);
    let null_page = |page| one.zones.is_null_page(page);
    let nulls = nulls.iter().enumerate();
    let nulls = counts(nulls.map(|(page, n)| if null_page(page) { Some(index.row_ends[page] - start(page)) } else { n }));
    column.table(Arc::clone(&index.row_ends), bounds, null_page, nulls, Some(counts(nans.iter())))
}

/// The indexes of one chunk in the form that parquet-rs reads statistics from.
#[derive(Debug)]
struct OneChunk {
    zones: ColumnIndexMetaData,
    offsets: OffsetIndexMetaData,
    at: (usize, usize),
}

impl PageIndexProvider for OneChunk {
    fn has_offset_indexes(&self) -> bool {
        true
    }
    fn has_column_indexes(&self) -> bool {
        true
    }
    fn column_index(&self, group: usize, leaf: usize) -> Option<&ColumnIndexMetaData> {
        (self.at == (group, leaf)).then_some(&self.zones)
    }
    fn offset_index(&self, group: usize, leaf: usize) -> Option<&OffsetIndexMetaData> {
        (self.at == (group, leaf)).then_some(&self.offsets)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

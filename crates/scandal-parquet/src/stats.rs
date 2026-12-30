//! Statistics as zone tables.

use std::any::Any;
use std::sync::Arc;

use crate::metadata::ParquetSchemaMap;
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray};
use arrow_schema::{DataType, Field};
use arrow_select::nullif::nullif;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::decode_column_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use scandal::condition::{InclusiveUpper, ZoneColumns, ZoneTable};
use scandal::plan::FieldOrdinal;
use scandal::plan::{Cell, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::chunk::Chunk;
use crate::dictionary::Dictionary;
use crate::footer::Footer;
use crate::pages::PageIndex;

type Arrow<T> = Result<T, parquet::errors::ParquetError>;

impl Chunk {
    /// The signed integer bounds are unscaled, like the stored decimal.
    /// Legacy signed and type-defined order agree on these signed integers.
    /// Both bounds must enclose the data but neither need occur in it.
    pub(crate) fn proves_decimal_precision(&self) -> bool {
        let DType::Decimal(dtype, _) = &self.dtype else {
            return false;
        };
        let limit = 10_i128
            .checked_pow(u32::from(dtype.precision()))
            .unwrap_or(i128::MAX);
        let bounds = match self.meta().statistics() {
            Some(Statistics::Int32(s)) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(&a, &b)| (i128::from(a), i128::from(b))),
            Some(Statistics::Int64(s)) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(&a, &b)| (i128::from(a), i128::from(b))),
            _ => None,
        };
        bounds.is_some_and(|(lo, hi)| -limit < lo && lo <= hi && hi < limit)
            && ParquetStatsExtractor::has_sound_bounds(
                &self.footer.schema,
                &self.footer.metadata,
                self.leaf,
            )
    }
}

/// How to read the statistics of one leaf column.
pub(crate) struct Column<'a> {
    footer: &'a Footer,
    converter: StatisticsConverter<'a>,
    field: &'a Field,
    dtype: DType,
    leaf: usize,
}

/// Both Parquet Statistics and ColumnIndex guarantee directional bounds.
/// is_max_value_exact says whether the upper bound occurs in the data.
struct Bounds {
    min: ArrowArrayRef,
    max: ArrowArrayRef,
}

impl<'a> Column<'a> {
    fn try_new(footer: &'a Footer, ordinal: FieldOrdinal) -> VortexResult<Option<Self>> {
        let leaves = footer.schema.leaf_range(ordinal).unwrap_or(0..0);
        let field = footer.schema.arrow_schema().field(ordinal.0);
        if leaves.len() != 1 || field.data_type().is_nested() {
            return Ok(None);
        }
        let dtype = footer
            .schema
            .vortex_dtype()
            .as_struct_fields()
            .field_by_index(ordinal.0)
            .ok_or_else(|| vortex_err!("no such field"))?;
        Self::at(footer, field, dtype, leaves.start).map(Some)
    }

    pub(crate) fn at(
        footer: &'a Footer,
        field: &'a Field,
        dtype: DType,
        leaf: usize,
    ) -> VortexResult<Self> {
        let file = footer.metadata.file_metadata();
        let converter = StatisticsConverter::from_column_index(leaf, field, file.schema_descr())
            .map_err(|e| vortex_err!("{e}"))?
            .with_missing_null_counts_as_zero(false)
            .with_column_orders(file.column_orders().map(Vec::as_slice));
        Ok(Self {
            footer,
            converter,
            field,
            dtype,
            leaf,
        })
    }

    fn has_sound_bounds(&self) -> bool {
        ParquetStatsExtractor::has_sound_bounds(
            &self.footer.schema,
            &self.footer.metadata,
            self.leaf,
        )
    }

    fn table(
        &self,
        row_ends: Arc<[u64]>,
        bounds: Option<Bounds>,
        unusable: impl Fn(usize) -> bool,
        mut columns: ZoneColumns,
    ) -> VortexResult<ZoneTable> {
        let dtype = self.dtype.clone();
        if let Some(Bounds { min, max }) = bounds {
            // NaN is no bound, and a zone that says NaN on one side is wrong about the other too.
            let (lo, hi) = (nans(&min)?, nans(&max)?);
            let nan = |zone| {
                [&lo, &hi]
                    .into_iter()
                    .flatten()
                    .any(|nans| nans.value(zone))
            };
            let bad: BooleanArray = (0..row_ends.len())
                .map(|zone| Some(unusable(zone) || nan(zone)))
                .collect();
            // A required column has no nulls, but a bound may be unknown.
            let field = self.field.clone().with_nullable(true);
            let import = |bound: ArrowArrayRef| {
                let bound = if bad.has_true() {
                    nullif(&bound, &bad)?
                } else {
                    bound
                };
                ParquetStatsExtractor::import_stat_bounds_array(bound, &field, &self.footer.session)
            };
            let (min, max) = (import(min)?, import(max)?);
            if min.dtype().eq_ignore_nullability(&dtype) {
                columns = ZoneColumns {
                    min: Some(min),
                    upper: Some(InclusiveUpper(max)),
                    ..columns
                };
            }
        }
        ZoneTable::try_new(
            dtype,
            row_ends,
            columns,
            &mut self.footer.session.create_execution_ctx(),
        )
    }
}

fn nans(bound: &ArrowArrayRef) -> VortexResult<Option<BooleanArray>> {
    if !matches!(
        bound.data_type(),
        DataType::Float16 | DataType::Float32 | DataType::Float64
    ) {
        return Ok(None);
    }
    let bound = arrow_cast::cast(bound, &DataType::Float64).map_err(|e| vortex_err!("{e}"))?;
    Ok(Some(
        bound
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| Some(v.is_some_and(f64::is_nan)))
            .collect(),
    ))
}

fn counts(counts: impl Iterator<Item = Option<u64>>) -> ArrayRef {
    PrimitiveArray::from_option_iter(counts).into_array()
}

/// One zone per row group that has rows. None for a nested column.
pub(crate) fn groups(
    footer: &Footer,
    field: FieldOrdinal,
    row_ends: Arc<[u64]>,
    ordinals: &[usize],
) -> VortexResult<Option<ZoneTable>> {
    let Some(column) = Column::try_new(footer, field)? else {
        return Ok(None);
    };
    group_table(footer, column, row_ends, ordinals).map(Some)
}

pub(crate) fn group_table(
    footer: &Footer,
    column: Column<'_>,
    row_ends: Arc<[u64]>,
    ordinals: &[usize],
) -> VortexResult<ZoneTable> {
    let leaf = footer.projected(column.leaf);
    let groups: Vec<_> = ordinals
        .iter()
        .map(|&i| footer.group(i, column.leaf))
        .collect::<VortexResult<_>>()?;
    let read = || -> Arrow<_> {
        let all = || groups.iter().copied();
        let orders = footer
            .metadata
            .file_metadata()
            .column_orders()
            .and_then(|o| o.get(column.leaf - leaf..));
        let of =
            StatisticsConverter::from_column_index(leaf, column.field, groups[0].schema_descr())?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(orders);
        let nulls = of.row_group_null_counts(all())?;
        let nans = of.row_group_nan_counts(all())?;
        if !column.has_sound_bounds() {
            return Ok((nulls, nans, None));
        }
        let bounds = Bounds {
            min: of.row_group_mins(all())?,
            max: of.row_group_maxes(all())?,
        };
        Ok((nulls, nans, Some(bounds)))
    };
    let (nulls, nans, bounds) = read().map_err(|e| vortex_err!("{e}"))?;
    let deprecated = |zone: usize| {
        groups[zone]
            .column(leaf)
            .statistics()
            .is_none_or(|s| s.is_min_max_deprecated())
    };
    let flags = groups.iter().map(|g| g.column(leaf).statistics());
    let columns = ZoneColumns {
        min_exact: Some(
            flags
                .clone()
                .map(|s| s.is_some_and(Statistics::min_is_exact))
                .collect(),
        ),
        max_exact: Some(
            flags
                .map(|s| s.is_some_and(Statistics::max_is_exact))
                .collect(),
        ),
        null_count: Some(counts(nulls.iter())),
        nan_count: Some(counts(nans.iter())),
        estimated_distinct: matches!(column.dtype, DType::Utf8(_)).then(|| {
            counts(
                groups
                    .iter()
                    .map(|g| Dictionary::estimated_distinct(g.column(leaf))),
            )
        }),
        distinct_count: Some(counts(
            groups
                .iter()
                .map(|g| g.column(leaf).statistics()?.distinct_count_opt()),
        )),
        ..ZoneColumns::default()
    };
    column.table(row_ends, bounds, deprecated, columns)
}

impl Footer {
    pub fn column_index(
        &self,
        group: usize,
        leaf: usize,
    ) -> VortexResult<Option<Cell<ColumnIndexMetaData>>> {
        let meta = self.column(group, leaf)?;
        let Some(range) = meta.column_index_range() else {
            return Ok(None);
        };
        let physical = meta.column_type();
        let span = self.need(&range)?;
        Ok(Some(
            Cell::read(span, move |bytes| {
                let zones = decode_column_index(bytes, physical).map_err(|e| vortex_err!("{e}"))?;
                Ok(Step::Ready(zones, bytes.len()))
            })
            .keyed_range::<ColumnIndexMetaData>(span, self.ordinal(group, leaf)),
        ))
    }
}

/// One zone per page. None if the chunk has no column index.
pub(crate) fn pages(
    chunk: &Arc<Chunk>,
    field: FieldOrdinal,
    index: &Cell<PageIndex>,
) -> VortexResult<Option<Cell<ZoneTable>>> {
    let Some(column) = chunk.footer.column_index(chunk.group, chunk.leaf)? else {
        return Ok(None);
    };
    let owner = Arc::clone(chunk);
    let cell = Cell::read((index.clone(), column), move |(index, zones)| {
        let table = page_table(&owner, field, zones, index)?;
        let weight = table.weight();
        Ok(Step::Ready(table, weight))
    });
    Ok(Some(cell))
}

pub(crate) fn page_table(
    chunk: &Chunk,
    field: FieldOrdinal,
    zones: Arc<ColumnIndexMetaData>,
    index: Arc<PageIndex>,
) -> VortexResult<ZoneTable> {
    let footer = &chunk.footer;
    let column = Column::try_new(footer, field)?
        .ok_or_else(|| vortex_err!("a nested column has no zones"))?;
    let n = index.row_ends.len();
    if usize::try_from(zones.num_pages())? != n {
        return Err(vortex_err!(
            "Parquet column index has {} pages, not {n}",
            zones.num_pages()
        ));
    }
    let one = OneChunk {
        zones,
        offsets: Arc::clone(&index),
        at: (chunk.group, chunk.leaf),
    };
    let read = || -> Arrow<_> {
        let (of, group) = (&column.converter, [chunk.group]);
        let nulls = of.data_page_null_counts(&one, &group)?;
        let nans = of.data_page_nan_counts(&one, &group)?;
        if !column.has_sound_bounds() {
            return Ok((nulls, nans, None));
        }
        let bounds = Bounds {
            min: of.data_page_mins(&one, &group)?,
            max: of.data_page_maxes(&one, &group)?,
        };
        Ok((nulls, nans, Some(bounds)))
    };
    let (nulls, nans, bounds) = read().map_err(|e| vortex_err!("{e}"))?;
    let start = |page: usize| {
        page.checked_sub(1)
            .map_or(0, |before| index.row_ends[before])
    };
    let null_page = |page| one.zones.is_null_page(page);
    let nulls = nulls.iter().enumerate();
    let nulls = counts(nulls.map(|(page, n)| {
        if null_page(page) {
            Some(index.row_ends[page] - start(page))
        } else {
            n
        }
    }));
    column.table(
        Arc::clone(&index.row_ends),
        bounds,
        null_page,
        ZoneColumns {
            null_count: Some(nulls),
            nan_count: Some(counts(nans.iter())),
            ..ZoneColumns::default()
        },
    )
}

/// The indexes of one chunk in the form that parquet-rs reads statistics from.
#[derive(Debug)]
struct OneChunk {
    zones: Arc<ColumnIndexMetaData>,
    offsets: Arc<PageIndex>,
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
        (self.at == (group, leaf)).then_some(&self.offsets.offsets)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Hardened statistics extractor wrapping `parquet::arrow::arrow_reader::statistics::StatisticsConverter`.
pub struct ParquetStatsExtractor;

impl ParquetStatsExtractor {
    /// Returns `true` iff `column_order` defines a valid min/max total/type ordering for `col_descr`.
    #[must_use]
    pub(crate) fn is_column_order_sound(
        col_descr: &ColumnDescriptor,
        column_order: Option<ColumnOrder>,
    ) -> bool {
        let phys = col_descr.physical_type();
        let order = column_order.unwrap_or(ColumnOrder::UNDEFINED);
        match order {
            ColumnOrder::UNKNOWN => false,
            ColumnOrder::UNDEFINED => {
                // Pre-2.4.0 signed comparison is UNSOUND for BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY,
                // INT96, and unsigned logical/converted integer types.
                if matches!(
                    phys,
                    PhysicalType::BYTE_ARRAY
                        | PhysicalType::FIXED_LEN_BYTE_ARRAY
                        | PhysicalType::INT96
                ) {
                    return false;
                }
                !Self::is_unsigned_integer(col_descr)
            }
            ColumnOrder::INT96_TIMESTAMP_ORDER => phys == PhysicalType::INT96,
            ColumnOrder::IEEE_754_TOTAL_ORDER => {
                matches!(phys, PhysicalType::FLOAT | PhysicalType::DOUBLE)
                    || col_descr.logical_type_ref() == Some(&LogicalType::Float16)
            }
            ColumnOrder::TYPE_DEFINED_ORDER(sort_order) => {
                if phys == PhysicalType::INT96 {
                    return false;
                }
                !matches!(sort_order, parquet::basic::SortOrder::UNDEFINED)
            }
        }
    }

    /// Whether the bounds that `schema`'s file records for a leaf can be trusted, for its order
    /// and for its writer.
    #[must_use]
    pub fn has_sound_bounds(
        schema: &ParquetSchemaMap,
        metadata: &ParquetMetaData,
        leaf: usize,
    ) -> bool {
        let column = metadata.file_metadata().schema_descr().column(leaf);
        Self::bounds_sound(metadata, leaf, &column, schema.signed_decimal_bytes)
    }

    fn bounds_sound(
        metadata: &ParquetMetaData,
        leaf: usize,
        column: &ColumnDescriptor,
        signed_decimal_bytes: bool,
    ) -> bool {
        // A signed comparison of every byte can invert the order even
        // within one sign. Neither extreme is safe for pruning or answers.
        if signed_decimal_bytes
            && matches!(
                column.physical_type(),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
            )
            && (matches!(column.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || column.converted_type() == ConvertedType::DECIMAL)
        {
            return false;
        }
        Self::is_column_order_sound(column, Some(metadata.file_metadata().column_order(leaf)))
    }

    fn is_unsigned_integer(col_descr: &ColumnDescriptor) -> bool {
        if let Some(LogicalType::Integer(int_ty)) = col_descr.logical_type_ref()
            && !int_ty.is_signed
        {
            return true;
        }
        matches!(
            col_descr.converted_type(),
            ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64
        )
    }

    pub fn import_stat_bounds_array(
        arr: ArrowArrayRef,
        arrow_field: &Field,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        if arrow_field.extension_type_name().is_none()
            && matches!(arrow_field.data_type(), DataType::FixedSizeBinary(_))
        {
            let bin_arr = arrow_cast::cast(arr.as_ref(), &DataType::Binary)
                .map_err(|e| vortex_err!("{e}"))?;
            let bin_field = Field::new(
                arrow_field.name(),
                DataType::Binary,
                arrow_field.is_nullable(),
            );
            return session.arrow().from_arrow_array(bin_arr, &bin_field);
        }
        session.arrow().from_arrow_array(arr, arrow_field)
    }
}

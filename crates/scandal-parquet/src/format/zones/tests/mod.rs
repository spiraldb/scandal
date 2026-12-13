//! `zone_aggregates` answers checked against brute force over the rows each zone covers.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BinaryArray, BinaryViewArray, Date32Array, Date64Array,
    Decimal128Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggregateEmptyOptions, AggregateFnVTableExt, FieldId, IsSortedDescending, MetadataRequest,
    NumericalAggregateOpts,
};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};

use super::super::{PageIndexes, ParquetFile};
use crate::metadata::pq_err;
use crate::{ParquetSchemaMap, ParquetSession};

/// Rows per data page.
const PAGE_ROWS: usize = 4;

const MIN: usize = 0;
const MAX: usize = 1;
const NULLS: usize = 2;
const ASCENDING: usize = 3;
const DESCENDING: usize = 4;

/// The file, its row groups' row ranges and its pages' row ranges.
type Written = (ParquetFile, Vec<Range<usize>>, Vec<Range<usize>>);

/// How a test file is written and read back.
struct Spec {
    /// Nullable `k`, the column under test.
    k: Vec<Option<i64>>,
    rows_per_row_group: usize,
    /// Declared on every row group as `k`'s order: `Some(true)` descending.
    declared_descending: Option<bool>,
    page_index: bool,
}

/// `k` values with nulls, out of order: every fifth row from the fourth is null.
fn scrambled(n: usize) -> Vec<Option<i64>> {
    (0..n)
        .map(|i| (i % 5 != 3).then(|| i64::try_from((i * 37) % 23).unwrap_or(0) - 10))
        .collect()
}

/// The written file, plus the row range of every page (or row group without a page index), in
/// file order, from the footer the writer produced.
fn write(spec: &Spec) -> VortexResult<Written> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let n = spec.k.len();
    let mut props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(spec.rows_per_row_group))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_statistics_enabled(EnabledStatistics::Page);
    if let Some(descending) = spec.declared_descending {
        props = props.set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending,
            nulls_first: false,
        }]));
    }
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(spec.k.clone())),
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(n).unwrap_or(0),
            )),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props.build())).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    read_back(Bytes::from(buf), n, spec.page_index)
}

/// `bytes` opened as the scan opens it, plus the row range of every row group and every page.
fn read_back(bytes: Bytes, n: usize, page_index: bool) -> VortexResult<Written> {
    let policy = if page_index {
        PageIndexPolicy::Required
    } else {
        PageIndexPolicy::Skip
    };
    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .with_column_index_policy(policy)
            .with_offset_index_policy(policy)
            .parse_and_finish(&bytes)
            .map_err(pq_err)?,
    );
    // Row group and page boundaries as written, read independently of the code under test.
    let full = ParquetMetaDataReader::new()
        .with_offset_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .map_err(pq_err)?;
    let mut row_groups = Vec::new();
    let mut pages = Vec::new();
    let mut start = 0;
    for rg in 0..full.num_row_groups() {
        let rows = usize::try_from(full.row_group(rg).num_rows()).unwrap_or(0);
        let offsets = full
            .page_index()
            .and_then(|index| index.offset_index(rg, 0))
            .ok_or_else(|| vortex_err!("no offset index"))?;
        let firsts: Vec<usize> = offsets
            .page_locations()
            .iter()
            .map(|p| usize::try_from(p.first_row_index).unwrap_or(0))
            .collect();
        for (i, &first) in firsts.iter().enumerate() {
            let end = firsts.get(i + 1).copied().unwrap_or(rows);
            pages.push(start + first..start + end);
        }
        row_groups.push(start..start + rows);
        start += rows;
    }
    assert_eq!(start, n);

    let session = ParquetSession::new();
    let mut schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    let _ = schema_map.refresh_metadata(&metadata);
    let file = ParquetFile {
        object: scandal::io::ObjectSpec::nvme("test.parquet", None),
        metadata,
        schema_map,
        file_len: u64::try_from(bytes.len()).unwrap_or(0),
        row_count: u64::try_from(n).unwrap_or(0),
        session,
        page_indexes: PageIndexes::All,
        zone_answers: Arc::default(),
    };
    Ok((file, row_groups, pages))
}

/// The requests sort elimination asks, all over column `col`.
fn requests(file: &ParquetFile, col: usize) -> VortexResult<Vec<MetadataRequest>> {
    let sorted = IsSortedOptions { strict: false };
    [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        NullCount.bind(AggregateEmptyOptions),
        IsSorted.bind(sorted.clone()),
        IsSortedDescending.bind(sorted),
    ]
    .into_iter()
    .map(|func| MetadataRequest::top_field(file.dtype(), FieldId(col), func))
    .collect()
}

fn ask(file: &ParquetFile, grain: ZoneGrain) -> VortexResult<ZoneAnswers> {
    file.zone_aggregates(&requests(file, 0)?, grain)
        .ok_or_else(|| vortex_err!("no zone answers at {grain:?}"))
}

/// Request `request`'s answer for zone `zone`, `None` where metadata proves nothing.
fn at(answers: &ZoneAnswers, request: usize, zone: usize) -> Option<Scalar> {
    let mut ctx = ExecutionCtx::new(ParquetSession::new());
    let value = answers
        .column(request)
        .and_then(|column| column.execute_scalar(zone, &mut ctx))
        .unwrap_or_else(|e| unreachable!("{e}"));
    (!value.is_null()).then_some(value)
}

fn int(value: Option<&Scalar>) -> Option<i64> {
    value
        .filter(|s| !s.is_null())?
        .as_primitive_opt()?
        .as_opt::<i64>()?
}

fn count(value: Option<&Scalar>) -> Option<u64> {
    value
        .filter(|s| !s.is_null())?
        .as_primitive_opt()?
        .as_opt::<u64>()?
}

fn proven(value: Option<&Scalar>) -> Option<bool> {
    value.filter(|s| !s.is_null())?.as_bool_opt()?.value()
}

/// Every zone covers exactly `zones[i]` of `k` and its min, max and null count are exact.
fn assert_matches(answers: &ZoneAnswers, k: &[Option<i64>], zones: &[Range<usize>]) {
    assert_eq!(answers.zone_count(), zones.len(), "zone count");
    for (z, range) in zones.iter().enumerate() {
        let rows = &k[range.clone()];
        let values = rows.iter().flatten();
        let at = |i: usize| at(answers, i, z);
        assert_eq!(
            answers.zone_row_counts[z],
            u64::try_from(rows.len()).unwrap_or(0),
            "zone {z} rows"
        );
        assert_eq!(
            int(at(MIN).as_ref()),
            values.clone().min().copied(),
            "zone {z} min"
        );
        assert_eq!(int(at(MAX).as_ref()), values.max().copied(), "zone {z} max");
        let nulls = rows.iter().filter(|v| v.is_none()).count();
        assert_eq!(
            count(at(NULLS).as_ref()),
            u64::try_from(nulls).ok(),
            "zone {z} nulls"
        );
    }
}

#[test]
fn finest_answers_each_page_with_a_page_index() -> VortexResult<()> {
    // Row groups of 10, 10 and 2 rows: pages of 4, 4, 2 | 4, 4, 2 | 2.
    let spec = Spec {
        k: scrambled(22),
        rows_per_row_group: 10,
        declared_descending: None,
        page_index: true,
    };
    let (file, row_groups, pages) = write(&spec)?;
    assert_eq!(row_groups.len(), 3);
    assert!(pages.len() > row_groups.len());
    let answers = ask(&file, ZoneGrain::Finest)?;
    assert!(answers.fine);
    assert_matches(&answers, &spec.k, &pages);
    for zone in 0..answers.zone_count() {
        assert_eq!(proven(at(&answers, ASCENDING, zone).as_ref()), None);
        assert_eq!(proven(at(&answers, DESCENDING, zone).as_ref()), None);
    }
    Ok(())
}

#[test]
fn finest_falls_back_to_row_groups_without_a_page_index() -> VortexResult<()> {
    let spec = Spec {
        k: scrambled(22),
        rows_per_row_group: 10,
        declared_descending: None,
        page_index: false,
    };
    let (file, row_groups, _) = write(&spec)?;
    let answers = ask(&file, ZoneGrain::Finest)?;
    assert!(!answers.fine);
    assert_matches(&answers, &spec.k, &row_groups);
    Ok(())
}

#[test]
fn reorderable_is_row_groups_when_there_are_several() -> VortexResult<()> {
    let spec = Spec {
        k: scrambled(22),
        rows_per_row_group: 10,
        declared_descending: None,
        page_index: true,
    };
    let (file, row_groups, _) = write(&spec)?;
    let answers = ask(&file, ZoneGrain::Reorderable)?;
    assert!(!answers.fine);
    assert_matches(&answers, &spec.k, &row_groups);
    Ok(())
}

#[test]
fn reorderable_is_pages_in_a_single_row_group() -> VortexResult<()> {
    let spec = Spec {
        k: scrambled(14),
        rows_per_row_group: 1_000,
        declared_descending: None,
        page_index: true,
    };
    let (file, row_groups, pages) = write(&spec)?;
    assert_eq!(row_groups.len(), 1);
    assert!(pages.len() > 1);
    let answers = ask(&file, ZoneGrain::Reorderable)?;
    assert!(answers.fine);
    assert_matches(&answers, &spec.k, &pages);
    Ok(())
}

#[test]
fn declared_numeric_order_does_not_certify_signed_zeros() -> VortexResult<()> {
    let batch = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Float64Array::from(vec![-1.0, 0.0, -0.0, 1.0])) as ArrowArrayRef,
    )])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    for indexed in [false, true] {
        let (file, _, _) = read_back(bytes.clone(), 4, indexed)?;
        let answers = ask(&file, ZoneGrain::Finest)?;
        assert_eq!(proven(at(&answers, ASCENDING, 0).as_ref()), None);
    }
    Ok(())
}

#[test]
fn declared_descending_order_answers_is_sorted_descending() -> VortexResult<()> {
    let mut k: Vec<Option<i64>> = (0..14_i64).rev().map(|v| Some(v * 3)).collect();
    k.extend([None, None]);
    for page_index in [true, false] {
        let spec = Spec {
            k: k.clone(),
            rows_per_row_group: 8,
            declared_descending: Some(true),
            page_index,
        };
        let (file, row_groups, pages) = write(&spec)?;
        for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
            let answers = ask(&file, grain)?;
            let zones = if answers.fine { &pages } else { &row_groups };
            assert_matches(&answers, &spec.k, zones);
            for (zone, range) in zones.iter().enumerate() {
                assert_eq!(
                    proven(at(&answers, ASCENDING, zone).as_ref()),
                    None,
                    "{grain:?}"
                );
                // Reorderable row groups of a multi-row-group file don't report order, and a
                // declared order says nothing of where nulls sit in a zone mixing them with values.
                let nulls = spec.k[range.clone()].iter().filter(|v| v.is_none()).count();
                let nulls_placed = nulls == 0 || nulls == range.len();
                let expected = (grain == ZoneGrain::Finest && nulls_placed).then_some(true);
                assert_eq!(
                    proven(at(&answers, DESCENDING, zone).as_ref()),
                    expected,
                    "{grain:?} page_index={page_index}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn declared_ascending_order_answers_is_sorted() -> VortexResult<()> {
    let spec = Spec {
        k: (0..12_i64).map(Some).collect(),
        rows_per_row_group: 1_000,
        declared_descending: Some(false),
        page_index: true,
    };
    let (file, _, pages) = write(&spec)?;
    let answers = ask(&file, ZoneGrain::Finest)?;
    assert_matches(&answers, &spec.k, &pages);
    for zone in 0..answers.zone_count() {
        assert_eq!(proven(at(&answers, ASCENDING, zone).as_ref()), Some(true));
        assert_eq!(proven(at(&answers, DESCENDING, zone).as_ref()), None);
    }
    Ok(())
}

#[test]
fn requests_over_two_columns_are_not_answered() -> VortexResult<()> {
    let spec = Spec {
        k: scrambled(10),
        rows_per_row_group: 4,
        declared_descending: None,
        page_index: true,
    };
    let (file, _, _) = write(&spec)?;
    let mut mixed = requests(&file, 0)?;
    mixed.extend(requests(&file, 1)?);
    for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
        assert!(file.zone_aggregates(&mixed, grain).is_none());
    }
    Ok(())
}

/// Rows of every typed column below: three pages of [`PAGE_ROWS`].
const TYPED_ROWS: usize = 12;

/// Distinct, scrambled, never zero: the odd numbers `-11..=11` in a fixed shuffle.
fn signed_values() -> impl Iterator<Item = i64> {
    (0..TYPED_ROWS).map(|i| i64::try_from((i * 7) % TYPED_ROWS).unwrap_or(0) * 2 - 11)
}

/// Distinct, scrambled, `1..=12`.
fn unsigned_values() -> impl Iterator<Item = u64> {
    (0..TYPED_ROWS).map(|i| u64::try_from((i * 7) % TYPED_ROWS).unwrap_or(0) + 1)
}

/// One non-null column of every type sort elimination admits (`supports_ordered_zonemap_type`).
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "test values are small"
)]
fn admitted_columns() -> Vec<ArrowArrayRef> {
    let s = signed_values;
    let u = unsigned_values;
    let strings = || u().map(|v| format!("s{v:02}"));
    vec![
        Arc::new(Int8Array::from_iter_values(s().map(|v| v as i8))),
        Arc::new(Int16Array::from_iter_values(s().map(|v| v as i16))),
        Arc::new(Int32Array::from_iter_values(s().map(|v| v as i32))),
        Arc::new(Int64Array::from_iter_values(s())),
        Arc::new(UInt8Array::from_iter_values(u().map(|v| v as u8))),
        Arc::new(UInt16Array::from_iter_values(u().map(|v| v as u16))),
        Arc::new(UInt32Array::from_iter_values(u().map(|v| v as u32))),
        Arc::new(UInt64Array::from_iter_values(u())),
        Arc::new(Float32Array::from_iter_values(s().map(|v| v as f32 + 0.5))),
        Arc::new(Float64Array::from_iter_values(s().map(|v| v as f64 + 0.25))),
        Arc::new(Date32Array::from_iter_values(s().map(|v| v as i32 * 31))),
        Arc::new(Date64Array::from_iter_values(s().map(|v| v * 86_400_000))),
        Arc::new(TimestampSecondArray::from_iter_values(
            s().map(|v| v * 1_000),
        )),
        Arc::new(TimestampMillisecondArray::from_iter_values(
            s().map(|v| v * 1_000),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(s().map(|v| v * 1_000))
                .with_timezone("UTC"),
        ),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            s().map(|v| v * 1_000),
        )),
        Arc::new(Time32SecondArray::from_iter_values(
            u().map(|v| v as i32 * 60),
        )),
        Arc::new(Time32MillisecondArray::from_iter_values(
            u().map(|v| v as i32 * 60),
        )),
        Arc::new(Time64MicrosecondArray::from_iter_values(
            u().map(|v| v as i64 * 60),
        )),
        Arc::new(Time64NanosecondArray::from_iter_values(
            u().map(|v| v as i64 * 60),
        )),
        Arc::new(
            Decimal128Array::from_iter_values(s().map(|v| i128::from(v) * 100 + 25))
                .with_precision_and_scale(10, 2)
                .unwrap_or_else(|e| unreachable!("{e}")),
        ),
        Arc::new(
            Decimal128Array::from_iter_values(s().map(|v| i128::from(v) * 10_000 + 1))
                .with_precision_and_scale(38, 4)
                .unwrap_or_else(|e| unreachable!("{e}")),
        ),
        Arc::new(StringArray::from_iter_values(strings())),
        Arc::new(LargeStringArray::from_iter_values(strings())),
        Arc::new(StringViewArray::from_iter_values(strings())),
        Arc::new(BinaryArray::from_iter_values(strings())),
        Arc::new(LargeBinaryArray::from_iter_values(strings())),
        Arc::new(BinaryViewArray::from_iter_values(strings())),
    ]
}

/// A file of one non-null column `k`, with page statistics and a page index.
fn write_column(
    k: &ArrowArrayRef,
    rows_per_row_group: usize,
    page_index: bool,
) -> VortexResult<Written> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        k.data_type().clone(),
        false,
    )]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_row_group))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(k)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    read_back(Bytes::from(buf), k.len(), page_index)
}

/// The brute-force min and max of each zone of `k`, as nullable scalars of `k`'s file dtype.
fn expected_extrema(
    file: &ParquetFile,
    k: &ArrowArrayRef,
    zones: &[Range<usize>],
) -> VortexResult<Vec<(Scalar, Scalar)>> {
    let dtype = file
        .dtype()
        .as_struct_fields_opt()
        .and_then(|fields| fields.field_by_index(0))
        .ok_or_else(|| vortex_err!("no column k"))?
        .as_nullable();
    let field = Field::new("k", k.data_type().clone(), false);
    let column = file
        .session
        .arrow()
        .from_arrow_array(Arc::clone(k), &field)?;
    let mut ctx = ExecutionCtx::new(file.session.clone());
    zones
        .iter()
        .map(|range| {
            let values = range
                .clone()
                .map(|i| column.execute_scalar(i, &mut ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            let pick = |ordering| {
                values
                    .iter()
                    .reduce(|a, b| {
                        if b.partial_cmp(a) == Some(ordering) {
                            b
                        } else {
                            a
                        }
                    })
                    .ok_or_else(|| vortex_err!("empty zone"))?
                    .cast(&dtype)
            };
            Ok((pick(Ordering::Less)?, pick(Ordering::Greater)?))
        })
        .collect()
}

/// Every type sort elimination admits answers `Min` and `Max` on every zone, equal to the zone's
/// brute-force extrema: if a stored bound failed to decode or cast for some type, the rule would
/// silently stop firing for it.
#[test]
fn every_admitted_type_answers_min_and_max_per_zone() -> VortexResult<()> {
    for k in admitted_columns() {
        let ty = k.data_type().clone();
        // TODO: byte-array leaves (strings, binaries, decimals wider than 18 digits) never get page
        // zones: `extract_page_stats_for_leaf` marks their page bounds inexact, since a
        // `ColumnIndex` may truncate them, so `page_zones` gives up and the column falls back to
        // one zone per row group even though these short bounds are untruncated.
        let byte_array = matches!(
            ty,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        ) || matches!(ty, DataType::Decimal128(precision, _) if precision > 18);
        // Pages of one row group, then row groups without a page index.
        for (rows_per_row_group, page_index) in [(1_000, true), (PAGE_ROWS, false)] {
            let (file, row_groups, pages) = write_column(&k, rows_per_row_group, page_index)?;
            // Only the extrema: `IsSorted` has no result type over extension types like dates.
            let extrema = &requests(&file, 0)?[..=MAX];
            let answers = file
                .zone_aggregates(extrema, ZoneGrain::Finest)
                .ok_or_else(|| vortex_err!("{ty}: no zone answers"))?;
            assert_eq!(answers.fine, page_index && !byte_array, "{ty} fine");
            let zones = if answers.fine { &pages } else { &row_groups };
            assert_eq!(answers.zone_count(), zones.len(), "{ty} zone count");
            // The fallback to a single row group is the only case with fewer than two zones.
            let fallback = page_index && byte_array;
            assert!(
                zones.len() >= 2 || fallback,
                "{ty}: {:?} zones",
                zones.len()
            );
            let expected = expected_extrema(&file, &k, zones)?;
            for (z, (min, max)) in expected.into_iter().enumerate() {
                assert_eq!(at(&answers, MIN, z), Some(min), "{ty} zone {z} min");
                assert_eq!(at(&answers, MAX, z), Some(max), "{ty} zone {z} max");
            }
        }
    }
    Ok(())
}

/// A float zone bounded below by `+0.0` doesn't answer `Min`, by design: Parquet writers may
/// record `-0.0` and `+0.0` interchangeably, so the bound is widened to `-0.0` and marked inexact.
#[test]
fn float_zone_with_zero_min_does_not_answer_min() -> VortexResult<()> {
    let k: ArrowArrayRef = Arc::new(Float64Array::from_iter_values([
        3.5, 0.0, 1.5, 2.5, 7.5, 5.5, 6.5, 4.5,
    ]));
    let (file, row_groups, pages) = write_column(&k, 1_000, true)?;
    assert_eq!(pages.len(), 2);
    let answers = ask(&file, ZoneGrain::Finest)?;
    // TODO: `ZoneStats::from_raw_bounds` marks the whole zone inexact, not just its min, so the
    // zero page also loses `Max`, fails `describes`, and drops the file from page zones to its one
    // row group, which loses both bounds the same way.
    assert!(!answers.fine);
    assert_eq!(answers.zone_count(), row_groups.len());
    assert_eq!(at(&answers, MIN, 0), None);
    assert_eq!(at(&answers, MAX, 0), None);
    Ok(())
}

mod bounds;
mod differential;

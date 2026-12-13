//! The zone table's answers against the scalar `FileZones::answer` path they replace, over the
//! statistics edge cases: `NaN` and signed-zero float bounds, writer-truncated strings (including
//! truncated maxes equal to their mins), dates, and every null ratio, at page and row-group grain.

use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggregateEmptyOptions, AggregateFnVTableExt, FieldId, IsSortedDescending, MetadataRequest,
    NumericalAggregateOpts, ValueBound,
};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_error::{VortexResult, vortex_err};

use super::super::super::ParquetFile;
use super::{PAGE_ROWS, read_back};
use crate::metadata::pq_err;

/// Rows per test column: several pages per row group, several row groups.
const ROWS: usize = 64;

/// Every request the table answers or defers, that has a result type over `col`'s type.
fn requests(file: &ParquetFile) -> VortexResult<Vec<MetadataRequest>> {
    let sorted = IsSortedOptions { strict: false };
    let funcs = [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        Min.bind(NumericalAggregateOpts::skip_nans()),
        NullCount.bind(AggregateEmptyOptions),
        NanCount.bind(AggregateEmptyOptions),
        IsSorted.bind(sorted.clone()),
        IsSortedDescending.bind(sorted),
    ];
    let mut requests = Vec::new();
    for upper in [false, true] {
        let request =
            MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), upper)?);
        if request.return_dtype().is_some() {
            requests.push(request);
        }
    }
    for func in funcs {
        let request = MetadataRequest::top_field(file.dtype(), FieldId(0), func)?;
        if request.return_dtype().is_some() {
            requests.push(request);
        }
    }
    Ok(requests)
}

/// `values` with every row whose index is `nulls(i)` nulled.
fn with_nulls<T: Clone>(values: &[T], null_ratio: usize, i: usize) -> Option<T> {
    // 0: none, 50: every other row, 100: all.
    let null = match null_ratio {
        0 => false,
        50 => i % 2 == 1,
        _ => true,
    };
    (!null).then(|| values[i].clone())
}

/// The columns under test at `null_ratio` percent nulls.
fn columns(null_ratio: usize) -> Vec<ArrowArrayRef> {
    let ints: Vec<i64> = (0..ROWS)
        .map(|i| i64::try_from((i * 37) % 53).unwrap_or(0) - 20)
        .collect();
    // NaNs, both zeros, and ordinary values, so some pages hold each edge case.
    let floats: Vec<f64> = (0..ROWS)
        .map(|i| match i % 9 {
            0 => f64::NAN,
            1 => 0.0,
            2 => -0.0,
            _ => f64::from(u32::try_from(i).unwrap_or(0)) * 0.5 - 7.0,
        })
        .collect();
    // Long strings, truncated by the writer (which increments truncated maxes, so the equal-bounds
    // guard is covered by `table::tests` instead).
    let strings: Vec<String> = (0..ROWS)
        .map(|i| format!("{}{:04}", "x".repeat(40), (i / 4) * 7 % 31))
        .collect();
    let dates: Vec<i32> = (0..ROWS)
        .map(|i| i32::try_from((i * 13) % 41).unwrap_or(0) * 30)
        .collect();
    vec![
        Arc::new(Int64Array::from_iter(
            (0..ROWS).map(|i| with_nulls(&ints, null_ratio, i)),
        )),
        Arc::new(Float64Array::from_iter(
            (0..ROWS).map(|i| with_nulls(&floats, null_ratio, i)),
        )),
        Arc::new(StringArray::from_iter(
            (0..ROWS).map(|i| with_nulls(&strings, null_ratio, i)),
        )),
        Arc::new(Date32Array::from_iter(
            (0..ROWS).map(|i| with_nulls(&dates, null_ratio, i)),
        )),
    ]
}

/// `k` written with a page index (or not), truncating byte-array statistics to 16 bytes.
fn write(
    k: &ArrowArrayRef,
    rows_per_row_group: usize,
    page_index: bool,
) -> VortexResult<ParquetFile> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        k.data_type().clone(),
        true,
    )]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_row_group))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_statistics_truncate_length(Some(16))
        .set_column_index_truncate_length(Some(16))
        .build();
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(k)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    Ok(read_back(Bytes::from(buf), k.len(), page_index)?.0)
}

/// Every element of `actual` equals `expected`'s, by value and signed-zero-aware rendering.
fn assert_same(actual: &ZoneAnswers, expected: &ZoneAnswers, case: &str) -> VortexResult<()> {
    assert_eq!(actual.fine, expected.fine, "{case} fine");
    assert_eq!(
        actual.zone_row_counts.as_slice(),
        expected.zone_row_counts.as_slice(),
        "{case} rows"
    );
    assert_eq!(
        actual.columns.len(),
        expected.columns.len(),
        "{case} columns"
    );
    let mut ctx = ExecutionCtx::new(crate::ParquetSession::new());
    for (r, (a, e)) in actual.columns.iter().zip(&expected.columns).enumerate() {
        assert_eq!(a.dtype(), e.dtype(), "{case} request {r} dtype");
        assert_eq!(a.len(), e.len(), "{case} request {r} len");
        for z in 0..e.len() {
            let (a, e) = (
                a.execute_scalar(z, &mut ctx)?,
                e.execute_scalar(z, &mut ctx)?,
            );
            assert_eq!(
                format!("{a:?}"),
                format!("{e:?}"),
                "{case} request {r} zone {z}"
            );
        }
    }
    Ok(())
}

#[test]
fn table_answers_equal_the_scalar_path() -> VortexResult<()> {
    let mut page_grained = 0;
    for null_ratio in [0, 50, 100] {
        for k in columns(null_ratio) {
            let ty = k.data_type().clone();
            // One row group (page grain where pages are exact), several, and no page index.
            for (rows_per_row_group, page_index) in [(ROWS, true), (16, true), (16, false)] {
                let file = write(&k, rows_per_row_group, page_index)?;
                let requests = requests(&file)?;
                for grain in [ZoneGrain::Finest, ZoneGrain::Reorderable] {
                    let case = format!(
                        "{ty} nulls={null_ratio}% rg={rows_per_row_group} index={page_index} {grain:?}"
                    );
                    let dtype = file
                        .column_dtype(FieldId(0))
                        .ok_or_else(|| vortex_err!("{case}"))?;
                    let expected = file
                        .column_zones(FieldId(0), grain)
                        .ok_or_else(|| vortex_err!("{case}: no scalar zones"))?
                        .answer(&requests, &dtype)?;
                    let table = file
                        .zone_table(FieldId(0), grain == ZoneGrain::Finest, false)
                        .ok_or_else(|| vortex_err!("{case}: no zone table"))?;
                    // Bounds and counts never take the scalar path, nor do non-float extrema.
                    let vectorized = table.answer(&requests, &file.session)?;
                    for (request, column) in requests.iter().zip(&vectorized) {
                        let extremum = request.is::<Min>() || request.is::<Max>();
                        assert!(
                            column.is_some() || (extremum && dtype.is_float()),
                            "{case}: {:?} took the scalar path",
                            request
                        );
                    }
                    let actual = file
                        .answer_zones(FieldId(0), &requests, grain)
                        .ok_or_else(|| vortex_err!("{case}: no answers"))?;
                    page_grained += usize::from(actual.fine);
                    assert_same(&actual, &expected, &case)?;
                }
            }
        }
    }
    assert!(page_grained > 0, "no case reached page grain");
    Ok(())
}

/// The writer counts `NaN`s (Parquet's `nan_count`), so a float zone's `NanCount` is proven and
/// the zone holding a `NaN` says so; statistics without one answer null, never a guessed zero.
#[test]
fn float_nan_counts_come_from_the_writer() -> VortexResult<()> {
    let k: ArrowArrayRef = Arc::new(Float64Array::from_iter_values([
        1.0,
        f64::NAN,
        2.0,
        3.0,
        4.0,
        5.0,
        6.0,
        7.0,
    ]));
    // Two row groups: the `NaN` keeps the file off page grain (`describes`).
    let file = write(&k, 4, true)?;
    let request = MetadataRequest::top_field(
        file.dtype(),
        FieldId(0),
        NanCount.bind(AggregateEmptyOptions),
    )?;
    let answers = file
        .zone_aggregates(&[request], ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no answers"))?;
    let mut ctx = ExecutionCtx::new(crate::ParquetSession::new());
    assert_eq!(answers.counts(0, &mut ctx)?, vec![Some(1), Some(0)]);
    Ok(())
}

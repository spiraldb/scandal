//! Fused filter-during-decode over PLAIN-encoded integer Parquet pages.

use super::decompress::{FastPageDecompressor, PageRangePlanner, PageStream, SparseChunkReader};
use super::hybrid_codes::{DefLevelSplitter, PageValidity};
use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescriptor;
use scandal::plan::{BoundExpression, LeafFilterPredicate, RowSet, match_leaf_filter_predicate};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::dtype::{DType, NativePType, PType};
use vortex_error::VortexResult;

type PageVisitor<'a> =
    dyn FnMut(&Page, Range<u64>, &[Range<u64>], &mut Vec<u64>) -> VortexResult<bool> + 'a;

/// Evaluates `predicate` directly over PLAIN-encoded integer pages of a Parquet column chunk.
///
/// Returns `None` for any unsupported physical/logical type, nested column, non-PLAIN encoding,
/// or unsupported predicate shape so the caller can fall back to `decode`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn try_eval_filter_on_chunk(
    col_meta: &ColumnChunkMetaData,
    col_descr: &ColumnDescriptor,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    page_locations: Option<&[PageLocation]>,
    dtype: &DType,
    rows: &RowSet,
    predicate: &BoundExpression,
    slices: &[(Range<u64>, Bytes)],
) -> Option<VortexResult<RowSet>> {
    if col_descr.max_rep_level() != 0
        || col_descr.max_def_level() > 1
        || col_meta.dictionary_page_offset().is_some()
    {
        return None;
    }
    let DType::Primitive(ptype, _) = dtype else {
        return None;
    };
    let width = window_range.end.checked_sub(window_range.start)?;
    if window_range.end > rg_rows
        || rows.bounds()?.end > width
        || (col_descr.max_def_level() == 1 && !dtype.is_nullable())
    {
        return None;
    }
    let pred = match_leaf_filter_predicate(predicate)?;

    // Dispatch once per chunk. Keep the page reader independent of the integer type.
    let scan = |visit: &mut PageVisitor<'_>| -> VortexResult<Option<RowSet>> {
        let mut surviving = Vec::new();
        let chunk = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let locations = page_locations
            .filter(|locs| PageRangePlanner::offset_index_is_sound(locs, &chunk, rg_rows));
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);
        let runs = PageRangePlanner::to_rg_row_runs(rows, &window_range, rg_rows);
        let mut pending = runs.as_slice();
        let mut stream = if locations.is_none() {
            Some(PageStream::try_new(
                Arc::clone(&reader),
                col_meta,
                rg_rows,
                None,
            )?)
        } else {
            None
        };
        let mut start = 0;
        let mut index = 0;
        while !pending.is_empty() {
            let end = if let Some(stream) = &mut stream {
                let Some(peek) = stream.peek_next()? else {
                    return Ok(None);
                };
                if peek.is_dictionary {
                    return Ok(None);
                }
                let Some(end) = u64::checked_add(start, peek.num_rows) else {
                    return Ok(None);
                };
                end
            } else {
                locations
                    .and_then(|locs| locs.get(index + 1))
                    .map_or(rg_rows, |loc| loc.first_row_index as u64)
            };
            if end <= start || end > rg_rows {
                return Ok(None);
            }
            let count = pending.partition_point(|run| run.start < end);
            if count == 0 {
                if let Some(stream) = &mut stream {
                    stream.skip_next()?;
                }
            } else {
                let page = if let Some(stream) = &mut stream {
                    stream.next_page()?
                } else if let Some(loc) = locations.and_then(|locs| locs.get(index)) {
                    // The offset index was checked against the chunk bounds above.
                    let offset = loc.offset as u64;
                    let raw = reader.slice_range(offset, loc.compressed_page_size as usize)?;
                    FastPageDecompressor::try_decode_page(&raw, offset, col_meta)?
                } else {
                    return Ok(None);
                };
                let Some(page) = page else { return Ok(None) };
                if matches!(&page, Page::DataPageV2 {num_rows, ..} if u64::from(*num_rows) != end - start)
                    || !page.is_data_page()
                    || page.encoding() != Encoding::PLAIN
                    || u64::from(page.num_values()) != end - start
                    || !visit(&page, start..end, &pending[..count], &mut surviving)?
                {
                    return Ok(None);
                }
                // A selection may continue into the next page.
                pending = &pending[count - usize::from(pending[count - 1].end > end)..];
            }
            index += 1;
            start = end;
        }
        Ok(Some(RowSet::from_indices(surviving)?))
    };

    macro_rules! integer {
        ($ty:ty) => {{
            let test = pred.typed::<$ty>()?;
            scan(&mut |page, span, runs, out| {
                let (bytes, validity) =
                    DefLevelSplitter::split_flat_page(page, col_descr.max_def_level())?;
                if let Page::DataPageV2 { num_nulls, .. } = page
                    && *num_nulls as usize != validity.logical_len() - validity.present_count()
                {
                    return Ok(false);
                }
                Ok(select_plain(
                    &test,
                    &bytes,
                    &validity,
                    span,
                    runs,
                    window_range.start,
                    <$ty>::from_le_bytes,
                    out,
                ))
            })
            .transpose()
        }};
    }
    match (col_descr.physical_type(), ptype) {
        (PhysicalType::INT32, PType::I32) => integer!(i32),
        (PhysicalType::INT32, PType::U32) => integer!(u32),
        (PhysicalType::INT64, PType::I64) => integer!(i64),
        (PhysicalType::INT64, PType::U64) => integer!(u64),
        _ => None,
    }
}

#[expect(clippy::too_many_arguments)]
fn select_plain<T: NativePType + Ord, const N: usize>(
    test: &LeafFilterPredicate<T>,
    bytes: &[u8],
    validity: &PageValidity,
    span: Range<u64>,
    runs: &[Range<u64>],
    window_start: u64,
    decode: impl Fn([u8; N]) -> T,
    out: &mut Vec<u64>,
) -> bool {
    let (values, tail) = bytes.as_chunks::<N>();
    if !tail.is_empty()
        || values.len() != validity.present_count()
        || validity.logical_len() as u64 != span.end - span.start
    {
        return false;
    }
    let mut cursor = 0;
    let mut physical = 0;
    for run in runs {
        let start = run.start.max(span.start);
        let end = run.end.min(span.end);
        let local = start - window_start..end - window_start;
        let Ok(lo) = usize::try_from(start - span.start) else {
            return false;
        };
        let Ok(hi) = usize::try_from(end - span.start) else {
            return false;
        };
        if let PageValidity::Nullable { valid, .. } = validity {
            // Nulls consume a logical row but no PLAIN bytes, including in gaps.
            physical += valid.count_range(cursor, lo);
            for (row, idx) in local.zip(lo..hi) {
                let value = if valid.value(idx) {
                    let Some(value) = values.get(physical) else {
                        return false;
                    };
                    physical += 1;
                    Some(decode(*value))
                } else {
                    None
                };
                if test.matches(value) {
                    out.push(row);
                }
            }
            cursor = hi;
        } else {
            out.extend(
                local
                    .zip(&values[lo..hi])
                    .filter_map(|(row, &value)| test.matches(Some(decode(value))).then_some(row)),
            );
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ParquetSession;
    use crate::metadata::pq_err;
    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
    use scandal::plan::{
        between, eq, gt, gt_eq, is_not_null, is_null, lit, lt, lt_eq, not_eq, root,
    };
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, PrimitiveArray};
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_error::vortex_err;
    use vortex_expr::ArrayExprExt;
    use vortex_functions::between::{BetweenOptions, StrictComparison};

    #[test]
    fn sparse_window_matches_vortex_on_indexed_and_streamed_pages() -> VortexResult<()> {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            check_sparse_window(version)?;
        }
        Ok(())
    }

    fn check_sparse_window(version: WriterVersion) -> VortexResult<()> {
        let data = [
            None,
            Some(i32::MIN),
            Some(-2),
            None,
            Some(-1),
            Some(0),
            None,
            Some(1),
            Some(2),
            None,
            Some(i32::MAX),
            Some(1),
            None,
            None,
            None,
            None,
            Some(-1),
            Some(0),
            Some(1),
            Some(2),
        ];
        let column: ArrayRef = Arc::new(Int32Array::from(data.to_vec()));
        let batch = RecordBatch::try_from_iter([("x", column)]).map_err(|e| vortex_err!("{e}"))?;
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_encoding(Encoding::PLAIN)
            .set_dictionary_enabled(false)
            .set_write_batch_size(4)
            .set_data_page_row_count_limit(4)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut buf = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(pq_err)?;
        writer.write(&batch).map_err(pq_err)?;
        writer.close().map_err(pq_err)?;
        let bytes = Bytes::from(buf);
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes)
            .map_err(pq_err)?;
        let col = meta.row_group(0).column(0);
        let index = meta
            .page_index()
            .and_then(|pi| pi.offset_index(0, 0))
            .ok_or_else(|| vortex_err!("missing offset index"))?;
        assert!(index.page_locations().len() >= 5);
        let len = bytes.len() as u64;
        let slices = [(0..len, bytes)];
        let array = PrimitiveArray::from_option_iter(data).into_array();
        let rows = RowSet::from_ranges([0..1, 2..6, 8..10, 11..18]);
        let mut ctx = ExecutionCtx::new(ParquetSession::new());
        for expr in [
            eq(root(), lit(0i32)),
            not_eq(root(), lit(1i32)),
            gt(root(), lit(i32::MIN)),
            gt_eq(root(), lit(1i32)),
            lt(lit(-1i32), root()),
            lt_eq(root(), lit(0i32)),
            is_null(root()),
            is_not_null(root()),
            between(
                root(),
                lit(-1i32),
                lit(1i32),
                BetweenOptions {
                    lower_strict: StrictComparison::NonStrict,
                    upper_strict: StrictComparison::Strict,
                },
            ),
        ] {
            let pred = expr.bind(array.dtype())?;
            let mask = array
                .clone()
                .apply_bound(&pred)?
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            let expected = (0..18).filter(|&i| {
                rows.contains(i) && mask.value(usize::try_from(i + 1).unwrap_or_default())
            });
            let expected = RowSet::from_indices(expected.collect())?;
            for locations in [None, Some(index.page_locations().as_slice())] {
                let actual = try_eval_filter_on_chunk(
                    col,
                    col.column_descr(),
                    len,
                    20,
                    1..19,
                    locations,
                    array.dtype(),
                    &rows,
                    &pred,
                    &slices,
                )
                .ok_or_else(|| vortex_err!("unexpected fallback for {pred:?}"))??;
                assert_eq!(actual.to_runs_vec(), expected.to_runs_vec(), "{pred:?}");
            }
        }
        Ok(())
    }
}

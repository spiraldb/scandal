//! Scheduling a projected page once must still allow finer predicate proofs.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::ScanHints;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{ColMask, FieldId, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_err};

use super::{Trace, open_file};
use crate::metadata::pq_err;

#[test]
fn unused_wide_column_cannot_split_a_demanded_page() -> VortexResult<()> {
    // Each payload page crosses multiple filter pages. The large string column
    // would cut every payload page if its resident index drove scheduling.
    let rows = 0..1_536_u64;
    let keep = |row: u64| (row / 192).is_multiple_of(2) || row % 2 == 1;
    let strings = "x".repeat(96);
    let batch = RecordBatch::try_from_iter([
        (
            "filter",
            Arc::new(UInt32Array::from_iter_values(
                rows.clone().map(|row| u32::from(keep(row))),
            )) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(UInt64Array::from_iter_values(rows.clone())) as ArrayRef,
        ),
        (
            "unused",
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|_| &strings),
            )) as ArrayRef,
        ),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(512)
        .set_column_data_page_size_limit(ColumnPath::from("filter"), 750)
        .set_column_data_page_size_limit(ColumnPath::from("unused"), 38_000)
        .set_write_batch_size(64)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::in_memory(), true)?;
    let indexes = file
        .metadata()
        .page_index()
        .ok_or_else(|| vortex_err!("missing index"))?;
    let pages = |col| {
        indexes
            .offset_index(0, col)
            .map(|index| index.page_locations())
            .ok_or_else(|| vortex_err!("missing column index"))
    };
    for (col, step) in [(0, 192), (1, 512), (2, 384)] {
        let starts = pages(col)?
            .iter()
            .map(|p| p.first_row_index)
            .collect::<Vec<_>>();
        assert_eq!(starts, (0..1_536).step_by(step).collect::<Vec<_>>());
    }
    let filter = bound::eq(
        bound::col("filter", file.dtype().clone()),
        bound::lit(1_u32),
    );
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColMask::from_indices(vec![FieldId(1)]),
    )?
    .with_hints(ScanHints {
        target_morsel_rows: Some(256),
        ..ScanHints::default()
    });
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file.clone()))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    assert_eq!(
        trace.payload,
        rows.filter(|&row| keep(row)).collect::<Vec<_>>()
    );
    let (start, len) = file.metadata().row_group(0).column(2).byte_range();
    assert!(!trace.touches(start..start + len));
    for (i, page) in pages(0)?.iter().enumerate() {
        let start = u64::try_from(page.offset)?;
        assert_eq!(
            trace.touches(start..start + u64::try_from(page.compressed_page_size)?),
            i % 2 == 1
        );
    }
    for page in pages(1)? {
        let offset = u64::try_from(page.offset)?;
        let reads = trace
            .reads
            .iter()
            .filter(|read| read.contains(&offset))
            .count();
        assert_eq!(
            reads, 1,
            "repeated payload read at {offset}, {:?}",
            trace.reads
        );
    }
    Ok(())
}

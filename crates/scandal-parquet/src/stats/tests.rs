use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use futures::FutureExt;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_error::{VortexResult, vortex_err};

use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::plan::{AggRequest, FieldId, IoCx, ZoneSelection, ZoneSource};

use super::{ParquetColumnZoneSource, ParquetZoneSource};
use crate::metadata::pq_err;
use crate::{ParquetBloomStore, ParquetSchemaMap, ParquetSession};

#[test]
fn sparse_max_preserves_page_coverage_across_compacted_windows() -> VortexResult<()> {
    let keys: ArrayRef = Arc::new(Int32Array::from_iter_values(0..16_384));
    let batch = RecordBatch::try_from_iter([("key", keys)]).map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(8192)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&Bytes::from(buf))
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    let max = AggRequest::root(
        schema
            .vortex_dtype()
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_by_index(0))
            .ok_or_else(|| vortex_err!("missing field"))?,
        Max.bind(NumericalAggregateOpts::default()),
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut io_session = scope.session();
    let mut io = IoCx::new(&scope, &mut io_session);
    for cuts in [3, 4096] {
        // Skip alternating rows on page one and retain all of page two.
        let mut windows: Vec<_> = (0..8192_u64)
            .step_by(2)
            .take(cuts)
            .map(|i| i..i + 1)
            .collect();
        windows.push(8192..16_384);
        let source = ParquetZoneSource::new_for_windows(
            0,
            &windows,
            Arc::clone(&metadata),
            schema.clone(),
            session.clone(),
            Arc::new(ParquetBloomStore::new(ObjectId(0), Arc::clone(&metadata))),
        );
        let source = ParquetColumnZoneSource::new(Arc::new(source), FieldId(0));
        assert_eq!(source.zone_bounds().len(), windows.len());
        let zones: ZoneSelection = (0..windows.len()).map(|z| z == 1 || z == cuts).collect();
        let result = source
            .eval_aggregate(&max, &zones, &mut io)
            .now_or_never()
            .ok_or_else(|| vortex_err!("expected resident page statistics"))??;
        assert_eq!(result.len(), 2);
        assert!(result[0].is_none());
        assert_eq!(
            result[1].as_ref().map(i32::try_from).transpose()?,
            Some(16_383)
        );
    }
    Ok(())
}

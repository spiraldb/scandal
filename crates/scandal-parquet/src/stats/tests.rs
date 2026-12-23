use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use futures::FutureExt;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::plan::{AggRequest, FieldOrdinal, IoContext, ZoneSelection, ZoneSource};

use super::{ParquetColumnZoneSource, ParquetZoneSource};
use crate::metadata::pq_err;
use crate::{ParquetBloomStore, ParquetSchemaMap, ParquetSession};

#[test]
fn sparse_max_preserves_page_coverage_across_sibling_windows() -> VortexResult<()> {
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
    let mut io = IoContext::new(&scope, &mut io_session);
    let mut ctx = ExecutionCtx::new(session.clone());
    let group = ParquetZoneSource::new(
        0,
        Arc::clone(&metadata),
        schema,
        session,
        Arc::new(ParquetBloomStore::new(ObjectId(0), metadata)),
    );
    // The same physical page can be clipped differently in sibling plans.
    // A complete second page retains its exact maximum in every window.
    for start in [1, 3, 4096, 8191] {
        let source =
            ParquetColumnZoneSource::new(Arc::new(group.window(start..16_384)), FieldOrdinal(0))
                .ok_or_else(|| vortex_err!("missing page partition"))?;
        let source = Arc::new(source);
        let zones: ZoneSelection = [true, true].into_iter().collect();
        let kernel = Arc::clone(&source)
            .resident_aggregates(&[max.clone(), AggRequest::row_count()], &zones)
            .ok_or_else(|| vortex_err!("expected owned page aggregation"))?;
        let columns = kernel(&mut ctx)?;
        assert_eq!(source.zone_bounds().len(), 2);
        let result = (source.as_ref() as &dyn ZoneSource)
            .eval_aggregate(&max, &zones, &mut io)
            .now_or_never()
            .ok_or_else(|| vortex_err!("expected resident page statistics"))??;
        assert_eq!(columns[0], result);
        assert_eq!(
            columns[1],
            [
                Some(Scalar::from(8192 - start)),
                Some(Scalar::from(8192_u64))
            ]
        );
        assert_eq!(result.len(), 2);
        assert!(result[0].is_none());
        assert_eq!(
            result[1].as_ref().map(i32::try_from).transpose()?,
            Some(16_383)
        );
    }
    Ok(())
}

//! Filters whose physical values or backing object differ from the scan binding.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date64Array, Int64Array, RecordBatch};
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Type as PhysicalType;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit};

use scandal::compile::MembershipClause;
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::plan::{IoContext, bound};

use crate::format::ParquetFile;
use crate::metadata::pq_err;
use crate::tests::run_sans_io;
use crate::{ParquetBloomStore, ParquetSession};

const DAY_MS: i64 = 86_400_000;

fn write_file(scheduler: &Arc<IoScheduler>) -> VortexResult<(Bytes, ObjectId, ParquetFile)> {
    let dates: ArrayRef = Arc::new(Date64Array::from(vec![DAY_MS]));
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![7_i64]));
    let batch = RecordBatch::try_from_iter([("date", dates), ("key", keys)])
        .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_coerce_types(true)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(true)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("pq-unsupported-bloom"),
        16,
        None,
        u64::try_from(bytes.len()).ok(),
    );
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let (file, _, _) = run_sans_io(
        scheduler,
        &bytes,
        ParquetFile::open(&spec, ParquetSession::new(), &mut io),
    )?;
    Ok((bytes, scheduler.register(spec), file))
}

#[test]
fn date64_milliseconds_cannot_probe_int32_days() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let (bytes, object, file) = write_file(&scheduler)?;
    let schema = file.schema_map();
    let chunk = file.metadata().column_chunk(0, 0).map_err(pq_err)?;
    assert_eq!(chunk.column_type(), PhysicalType::INT32);
    assert!(chunk.statistics().is_none());
    assert!(chunk.bloom_filter_offset().is_some());
    assert_eq!(
        schema.arrow_schema().field(0).data_type(),
        &DataType::Date64
    );

    // The literal fits in i32, but the writer hashed 1, not 86_400_000.
    let date = Scalar::extension::<Date>(TimeUnit::Milliseconds, Scalar::from(DAY_MS));
    let column = bound::col("date", schema.vortex_dtype().clone());
    let predicate = bound::eq(column, bound::lit(date));
    assert_eq!(MembershipClause::extract_all(&predicate).len(), 1);
    let store = ParquetBloomStore::new(object, Arc::clone(file.metadata()));
    assert!(store.index_cost(0, schema, &predicate).is_none());
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let (refuted, reads, _) = run_sans_io(
        &scheduler,
        &bytes,
        store.refutes(0, schema, &predicate, &mut io, |_| 1),
    )?;
    assert!(!refuted);
    assert_eq!(reads, 0);
    Ok(())
}

#[test]
fn external_chunk_offsets_do_not_address_the_footer_object() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let (bytes, object, file) = write_file(&scheduler)?;
    let schema = file.schema_map();
    let column = bound::col("key", schema.vortex_dtype().clone());
    let predicate = bound::eq(column, bound::lit(7_i64));
    let local = ParquetBloomStore::new(object, Arc::clone(file.metadata()));
    assert!(local.index_cost(0, schema, &predicate).is_some());

    // Keep the valid local offset and change only which object owns it.
    let mut footer = file.metadata().as_ref().clone().into_builder();
    let mut group = footer.take_row_groups().remove(0).into_builder();
    let mut columns = group.take_columns();
    columns[1] = columns[1]
        .clone()
        .into_builder()
        .set_file_path("other.parquet".to_owned())
        .build()
        .map_err(pq_err)?;
    let group = group.set_column_metadata(columns).build().map_err(pq_err)?;
    let metadata = footer.set_row_groups(vec![group]).build();
    let store = ParquetBloomStore::new(object, Arc::new(metadata));
    assert!(store.index_cost(0, schema, &predicate).is_none());
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let (filter, reads, _) = run_sans_io(&scheduler, &bytes, store.get_or_load(0, 1, &mut io))?;
    assert!(filter.is_none());
    assert_eq!(reads, 0);
    Ok(())
}

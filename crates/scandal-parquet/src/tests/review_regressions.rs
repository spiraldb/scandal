use std::sync::Arc;

use arrow_array::{
    Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray as ArrowStructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::{Compression, Type as PhysicalType};
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaDataBuilder, ParquetMetaDataReader,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::decode_column_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, BoundExpression, DecodeContext,
    FieldOrdinal, LeafNode, MetadataRequest, NumericalAggregateOpts, ReadBuffers, RowSet,
    ZoneSource,
};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Constant, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::Scalar;
use vortex_buffer::{BitBufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_err};

use crate::metadata::pq_err;
use crate::pages::decompress::{PageRangePlanner, SequentialPageStream, SparseChunkReader};
use crate::shredded_pack::ShreddedPack;
use crate::stats::ParquetColumnZoneSource;
use crate::{
    ParquetBloomStore, ParquetSchemaMap, ParquetSession, ParquetStatsExtractor, ParquetZoneSource,
};

#[derive(Debug)]
struct OverridePageIndex {
    inner: Arc<dyn PageIndexProvider>,
    drop_offset_leaf: Option<usize>,
    override_col_index: Option<(usize, ColumnIndexMetaData)>,
}

impl PageIndexProvider for OverridePageIndex {
    fn has_offset_indexes(&self) -> bool {
        self.inner.has_offset_indexes()
    }

    fn has_column_indexes(&self) -> bool {
        self.inner.has_column_indexes()
    }

    fn column_index(
        &self,
        row_group_idx: usize,
        column_idx: usize,
    ) -> Option<&ColumnIndexMetaData> {
        if let Some((leaf, ref col_idx)) = self.override_col_index
            && row_group_idx == 0
            && column_idx == leaf
        {
            return Some(col_idx);
        }
        self.inner.column_index(row_group_idx, column_idx)
    }

    fn offset_index(
        &self,
        row_group_idx: usize,
        column_idx: usize,
    ) -> Option<&OffsetIndexMetaData> {
        if self.drop_offset_leaf == Some(column_idx) && row_group_idx == 0 {
            return None;
        }
        self.inner.offset_index(row_group_idx, column_idx)
    }

    fn as_any(&self) -> &(dyn std::any::Any + 'static) {
        self
    }
}

#[test]
fn float_count_skip_nans_does_not_trust_footer_zero_nans() -> VortexResult<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("f_nullable", DataType::Float64, true),
        Field::new("f_required", DataType::Float64, false),
        Field::new("i_nullable", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(vec![
                Some(1.0),
                Some(f64::NAN),
                None,
                Some(2.0),
                Some(f64::NAN),
            ])),
            Arc::new(Float64Array::from(vec![1.0, f64::NAN, 2.0, 3.0, f64::NAN])),
            Arc::new(Int64Array::from(vec![
                Some(10),
                None,
                Some(20),
                Some(30),
                None,
            ])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let mut raw = Vec::new();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(raw);

    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;

    let skip_nan_opts = NumericalAggregateOpts { skip_nans: true };
    let count_skip_nans = Count.bind(skip_nan_opts);
    let keep_nan_opts = NumericalAggregateOpts { skip_nans: false };
    let count_all_non_null = Count.bind(keep_nan_opts);
    let null_count = NullCount.bind(AggregateEmptyOptions);

    // 1. Float columns with `Count(skip_nans: true)` MUST NOT claim `nan_count = 0` from footer!
    for col_idx in [0usize, 1usize] {
        let req = MetadataRequest::Exact(AggRequest::top_field(
            schema_map.vortex_dtype(),
            FieldOrdinal(col_idx),
            count_skip_nans.clone(),
        )?);
        let answers = ParquetStatsExtractor::group_summaries(
            &metadata,
            &schema_map,
            &session,
            &req,
            metadata.row_groups().iter(),
        );
        assert_eq!(
            answers,
            Some(vec![None]),
            "float col {col_idx} Count(skip_nans: true) must NOT fabricate nan_count=0 from footer"
        );
    }

    // 2. Float columns with `Count(skip_nans: false)` and `NullCount` still fast-path accurately.
    let f0_count = MetadataRequest::Exact(AggRequest::top_field(
        schema_map.vortex_dtype(),
        FieldOrdinal(0),
        count_all_non_null,
    )?);
    assert_eq!(
        ParquetStatsExtractor::group_summaries(
            &metadata,
            &schema_map,
            &session,
            &f0_count,
            metadata.row_groups().iter(),
        ),
        Some(vec![Some(Scalar::from(4u64))])
    );
    let f0_nulls = MetadataRequest::Exact(AggRequest::top_field(
        schema_map.vortex_dtype(),
        FieldOrdinal(0),
        null_count,
    )?);
    assert_eq!(
        ParquetStatsExtractor::group_summaries(
            &metadata,
            &schema_map,
            &session,
            &f0_nulls,
            metadata.row_groups().iter(),
        ),
        Some(vec![Some(Scalar::from(1u64))])
    );

    // 3. Non-float column with `Count(skip_nans: true)` still fast-paths accurately.
    let i_count = MetadataRequest::Exact(AggRequest::top_field(
        schema_map.vortex_dtype(),
        FieldOrdinal(2),
        count_skip_nans,
    )?);
    assert_eq!(
        ParquetStatsExtractor::group_summaries(
            &metadata,
            &schema_map,
            &session,
            &i_count,
            metadata.row_groups().iter(),
        ),
        Some(vec![Some(Scalar::from(3u64))])
    );
    Ok(())
}

#[test]
fn shredded_pack_mixed_offset_index_fragmented_bitmap() -> VortexResult<()> {
    // Struct<a: Int32, b: Int32> with 4 data pages per leaf (64 rows/page, 256 rows total).
    // Leaf 0 retains its OffsetIndex, while leaf 1 has its OffsetIndex stripped.
    // A fragmented bitmap touching only page 0 and page 3 (skipping pages 1 and 2) causes
    // `plan_multi_leaf_ranges` to omit gap pages 1..=2 for leaf 0, so `ShreddedPack` MUST NOT
    // enter `bitmap_cluster_filter` and attempt to read unfetched gap pages!
    let n = 256usize;
    let a_vals: Vec<i32> = (0..n)
        .map(|i| Ok(i32::try_from(i)? * 3))
        .collect::<VortexResult<_>>()?;
    let b_vals: Vec<i32> = (0..n)
        .map(|i| Ok(i32::try_from(i)? * 7 + 1))
        .collect::<VortexResult<_>>()?;
    let struct_fields: Fields = vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]
    .into();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(struct_fields.clone()),
        false,
    )]));
    let s_arr = ArrowStructArray::new(
        struct_fields,
        vec![
            Arc::new(Int32Array::from(a_vals.clone())),
            Arc::new(Int32Array::from(b_vals.clone())),
        ],
        None,
    );
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(s_arr)])
        .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .set_dictionary_enabled(false)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(raw);
    let file_len = file_bytes.len() as u64;

    let full_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&file_bytes)
        .map_err(pq_err)?;
    let orig_pi = Arc::clone(
        full_meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing page index"))?,
    );
    let leaf0_pages = orig_pi
        .offset_index(0, 0)
        .ok_or_else(|| vortex_err!("missing leaf 0 offset index"))?
        .page_locations()
        .len();
    assert!(
        leaf0_pages >= 4,
        "expected >= 4 pages on leaf 0, got {leaf0_pages}"
    );

    // Drop leaf 1's OffsetIndex while keeping leaf 0's OffsetIndex intact.
    let mixed_pi: Arc<dyn PageIndexProvider> = Arc::new(OverridePageIndex {
        inner: orig_pi,
        drop_offset_leaf: Some(1),
        override_col_index: None,
    });
    let mixed_meta = Arc::new(
        ParquetMetaDataBuilder::from(full_meta)
            .set_page_index(Some(mixed_pi))
            .build(),
    );

    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&mixed_meta, ArrowReaderOptions::new(), &session)?;
    let arrow_meta =
        ArrowReaderMetadata::try_new(Arc::clone(&mixed_meta), ArrowReaderOptions::new())
            .map_err(pq_err)?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("mixed-offset-index-shredded"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));

    let root_dt = schema_map
        .vortex_dtype()
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(0))
        .ok_or_else(|| vortex_err!("missing root struct dtype"))?;
    let arrow_field = Arc::clone(&schema_map.arrow_schema().fields()[0]);
    // `has_offset_index = false` mirrors `builder/groups.rs` when any leaf lacks an OffsetIndex.
    let pack = ShreddedPack::new(
        obj_id,
        0,
        n as u64,
        0..n as u64,
        FieldOrdinal(0),
        0..2,
        arrow_meta,
        arrow_field,
        root_dt,
        false,
        session.clone(),
    )
    .with_file_len(file_len);

    // Fragmented bitmap touching alternating rows in page 0 (0..64) and page 3 (192..256),
    // leaving pages 1 and 2 (64..192) completely unselected.
    let mut bits = BitBufferMut::new_unset(n);
    let mut expected_rows = Vec::new();
    for r in (0..64).step_by(2).chain((192..256).step_by(2)) {
        bits.set(r);
        expected_rows.push(r);
    }
    let rows = RowSet::from_mask(0, vortex_mask::Mask::from_buffer(bits.freeze()))?;

    // Serve ONLY the exact ranges planned by `pack.reads`.
    let mut reqs = Vec::new();
    pack.reads(&rows, &scandal::plan::ReadBuffers::empty(), &mut reqs)?;
    let entries = reqs
        .into_iter()
        .map(|r| {
            let range = r
                .target
                .read
                .response_range(Some(file_len))
                .ok_or_else(|| vortex_err!("missing range"))?;
            let s = usize::try_from(range.start)?;
            let e = usize::try_from(range.end)?;
            Ok((
                r.target,
                BufferHandle::new_host(ByteBuffer::from(file_bytes.slice(s..e))),
            ))
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let bufs = ReadBuffers::from_entries(entries);
    let mut col_cache = scandal::ColumnCache::new();
    let mut decode_cx = DecodeContext::new(&mut col_cache);

    let out = pack.decode(&rows, &bufs, &mut decode_cx)?;
    let mut ctx = session.create_execution_ctx();
    let s_out = out.execute::<StructArray>(&mut ctx)?;
    let out_a = s_out
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let out_b = s_out
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let exp_a: Vec<i32> = expected_rows.iter().map(|&r| a_vals[r]).collect();
    let exp_b: Vec<i32> = expected_rows.iter().map(|&r| b_vals[r]).collect();
    assert_eq!(out_a.as_slice::<i32>(), exp_a.as_slice());
    assert_eq!(out_b.as_slice::<i32>(), exp_b.as_slice());
    Ok(())
}

#[test]
fn column_page_table_float_signed_zero_nan_clipped_null_count_and_required_col() -> VortexResult<()>
{
    // 3 pages of 32 rows each = 96 rows:
    // - `f64_col`:
    //   - page 0: [+0.0, 1.0, ..., 31.0]    -> Min widens +0.0 to -0.0, Max = 31.0
    //   - page 1: [-31.0, ..., -1.0, -0.0]  -> Min = -31.0, Max widens -0.0 to +0.0
    //   - page 2: [10.0, ..., NaN, ..., 20] -> Min/Max both NULL
    // - `nullable_i32`:
    //   - page 0: 0 nulls
    //   - page 1: 5 nulls (partial)
    //   - page 2: 32 nulls (all null)
    // - `req_i32`: non-nullable Int32 with ColumnIndex.null_counts stripped -> ConstantArray(0u64)
    let mut f_vals = Vec::with_capacity(96);
    for i in 0..32 {
        f_vals.push(Some(if i == 0 { 0.0_f64 } else { i as f64 }));
    }
    for i in 0..32 {
        f_vals.push(Some(if i == 31 {
            -0.0_f64
        } else {
            -((31 - i) as f64)
        }));
    }
    // Page 2 is all-NaN -> Parquet writes absent min/max + nan_count = 32.
    for _ in 0..32 {
        f_vals.push(Some(f64::NAN));
    }

    let mut nullable_i32 = Vec::with_capacity(96);
    for i in 0..32 {
        nullable_i32.push(Some(i));
    }
    for i in 0..32 {
        nullable_i32.push(if i < 5 { None } else { Some(100 + i) });
    }
    for _ in 0..32 {
        nullable_i32.push(None);
    }

    let req_i32: Vec<i32> = (0..96).collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("f64_col", DataType::Float64, true),
        Field::new("nullable_i32", DataType::Int32, true),
        Field::new("req_i32", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(f_vals)),
            Arc::new(Int32Array::from(nullable_i32)),
            Arc::new(Int32Array::from(req_i32)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(32)
        .set_write_batch_size(32)
        .set_dictionary_enabled(false)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(raw);

    let full_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .map_err(pq_err)?;
    let orig_pi = Arc::clone(
        full_meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing page index"))?,
    );

    // Synthesize a 3-page INT32 ColumnIndex with `null_counts` omitted to simulate writers
    // that do not populate `ColumnIndex.null_counts` on required columns.
    let mut thrift_col_idx = Vec::new();
    // Field 1: null_pages = [false, false, false] (LIST of BOOL)
    thrift_col_idx.extend_from_slice(&[0x19, 0x32, 0x02, 0x02, 0x02]);
    // Field 2: min_values = [0i32, 32i32, 64i32] (LIST of BINARY)
    thrift_col_idx.extend_from_slice(&[0x19, 0x38]);
    for v in [0i32, 32, 64] {
        thrift_col_idx.push(4);
        thrift_col_idx.extend_from_slice(&v.to_le_bytes());
    }
    // Field 3: max_values = [31i32, 63i32, 95i32] (LIST of BINARY)
    thrift_col_idx.extend_from_slice(&[0x19, 0x38]);
    for v in [31i32, 63, 95] {
        thrift_col_idx.push(4);
        thrift_col_idx.extend_from_slice(&v.to_le_bytes());
    }
    // Field 4: boundary_order = ASCENDING (1 -> zigzag 2)
    thrift_col_idx.extend_from_slice(&[0x15, 0x02, 0x00]);
    let req_col_idx = decode_column_index(&thrift_col_idx, PhysicalType::INT32).map_err(pq_err)?;
    assert!(
        req_col_idx.null_counts().is_none(),
        "synthesized ColumnIndex must omit null_counts"
    );
    let override_pi: Arc<dyn PageIndexProvider> = Arc::new(OverridePageIndex {
        inner: orig_pi,
        drop_offset_leaf: None,
        override_col_index: Some((2, req_col_idx)),
    });
    let metadata = Arc::new(
        ParquetMetaDataBuilder::from(full_meta)
            .set_page_index(Some(Arc::clone(&override_pi)))
            .build(),
    );

    let session = ParquetSession::new();
    let schema_map = Arc::new(ParquetSchemaMap::try_new(
        &metadata,
        ArrowReaderOptions::new(),
        &session,
    )?);
    let bloom_store = Arc::new(ParquetBloomStore::new(ObjectId(1), Arc::clone(&metadata)));
    let full_rg_zone = ParquetZoneSource::new(
        0,
        Arc::clone(&metadata),
        Arc::clone(&schema_map),
        session.clone(),
        bloom_store,
    )
    .with_page_index(Some(override_pi));
    let mut ctx = session.create_execution_ctx();

    let min_fn = Min.bind(NumericalAggregateOpts::default());
    let max_fn = Max.bind(NumericalAggregateOpts::default());
    let null_fn = NullCount.bind(AggregateEmptyOptions);
    let nan_fn = NanCount.bind(AggregateEmptyOptions);

    // 1. Float ±0.0 widening and NaN page masking on full-RG ParquetColumnPageTable.
    let f_dtype = schema_map
        .vortex_dtype()
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(0))
        .ok_or_else(|| vortex_err!("missing f64 dtype"))?;
    let f_root = BoundExpression::new_root(f_dtype);
    let f_source = ParquetColumnZoneSource::new(Arc::new(full_rg_zone.clone()), FieldOrdinal(0))
        .ok_or_else(|| vortex_err!("expected ParquetColumnZoneSource for f64_col"))?;
    let scandal::compile::evidence::ProofColumn::Table { table: f_table, .. } = f_source
        .resident_proof_column(Some(&f_root))?
        .ok_or_else(|| vortex_err!("expected resident ProofColumn for f64_col"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table for f64_col");
    };
    assert_eq!(f_table.zones(), 3);

    let f_mins = f_table
        .proof_column(&min_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected columnar Min for f64_col"))?;
    let f_maxes = f_table
        .proof_column(&max_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected columnar Max for f64_col"))?;

    let min0: f64 = f_mins
        .execute_scalar(0, &mut ctx)?
        .as_primitive()
        .typed_value::<f64>()
        .ok_or_else(|| vortex_err!("expected non-null min[0]"))?;
    assert_eq!(
        min0.to_bits(),
        (-0.0_f64).to_bits(),
        "Min +0.0 MUST widen to -0.0"
    );
    let max1: f64 = f_maxes
        .execute_scalar(1, &mut ctx)?
        .as_primitive()
        .typed_value::<f64>()
        .ok_or_else(|| vortex_err!("expected non-null max[1]"))?;
    assert_eq!(
        max1.to_bits(),
        0.0_f64.to_bits(),
        "Max -0.0 MUST widen to +0.0"
    );
    assert!(
        f_mins.execute_scalar(2, &mut ctx)?.is_null(),
        "all-NaN page Min must be NULL"
    );
    assert!(
        f_maxes.execute_scalar(2, &mut ctx)?.is_null(),
        "all-NaN page Max must be NULL"
    );
    let f_nans = f_table
        .proof_column(&nan_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected columnar NanCount for f64_col"))?;
    assert_eq!(
        f_nans
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(0)
    );
    assert_eq!(
        f_nans
            .execute_scalar(2, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(32)
    );

    // 1b. Corrupt/legacy float ColumnIndex containing NaN in max_values[0] while min_values[0]
    //     is finite MUST mask BOTH Min and Max to NULL!
    let mut corrupt_f_ci = Vec::new();
    corrupt_f_ci.extend_from_slice(&[0x19, 0x32, 0x02, 0x02, 0x02]);
    corrupt_f_ci.extend_from_slice(&[0x19, 0x38]);
    for v in [1.0_f64, 2.0_f64, 3.0_f64] {
        corrupt_f_ci.push(8);
        corrupt_f_ci.extend_from_slice(&v.to_le_bytes());
    }
    corrupt_f_ci.extend_from_slice(&[0x19, 0x38]);
    for v in [f64::NAN, 4.0_f64, 5.0_f64] {
        corrupt_f_ci.push(8);
        corrupt_f_ci.extend_from_slice(&v.to_le_bytes());
    }
    corrupt_f_ci.extend_from_slice(&[0x15, 0x00, 0x00]);
    let corrupt_ci = decode_column_index(&corrupt_f_ci, PhysicalType::DOUBLE).map_err(pq_err)?;
    let corrupt_pi: Arc<dyn PageIndexProvider> = Arc::new(OverridePageIndex {
        inner: Arc::clone(
            metadata
                .page_index()
                .ok_or_else(|| vortex_err!("missing page index"))?,
        ),
        drop_offset_leaf: None,
        override_col_index: Some((0, corrupt_ci)),
    });
    let corrupt_zone = ParquetZoneSource::new(
        0,
        Arc::clone(&metadata),
        Arc::clone(&schema_map),
        session,
        Arc::new(ParquetBloomStore::new(ObjectId(2), Arc::clone(&metadata))),
    )
    .with_page_index(Some(corrupt_pi));
    let corrupt_src = ParquetColumnZoneSource::new(Arc::new(corrupt_zone), FieldOrdinal(0))
        .ok_or_else(|| vortex_err!("expected corrupt ParquetColumnZoneSource"))?;
    let scandal::compile::evidence::ProofColumn::Table {
        table: corrupt_tbl, ..
    } = corrupt_src
        .resident_proof_column(Some(&f_root))?
        .ok_or_else(|| vortex_err!("expected corrupt ProofColumn"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table");
    };
    let c_mins = corrupt_tbl
        .proof_column(&min_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected corrupt Min"))?;
    let c_maxes = corrupt_tbl
        .proof_column(&max_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected corrupt Max"))?;
    assert!(
        c_mins.execute_scalar(0, &mut ctx)?.is_null(),
        "page with NaN max bound must mask Min to NULL"
    );
    assert!(
        c_maxes.execute_scalar(0, &mut ctx)?.is_null(),
        "page with NaN max bound must mask Max to NULL"
    );
    assert_eq!(
        c_mins
            .execute_scalar(1, &mut ctx)?
            .as_primitive()
            .typed_value::<f64>(),
        Some(2.0)
    );

    // 2. Clipped-edge NullCount on nullable_i32:
    //    Window 16..80 clips page 0 (0 nulls -> 0), keeps page 1 (5 nulls -> 5), clips page 2 (all-null 32 -> 16).
    let n_dtype = schema_map
        .vortex_dtype()
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(1))
        .ok_or_else(|| vortex_err!("missing nullable_i32 dtype"))?;
    let n_root = BoundExpression::new_root(n_dtype);
    let n_src_a =
        ParquetColumnZoneSource::new(Arc::new(full_rg_zone.window(16..80)), FieldOrdinal(1))
            .ok_or_else(|| vortex_err!("expected ParquetColumnZoneSource for nullable_i32"))?;
    let scandal::compile::evidence::ProofColumn::Table { table: n_tbl_a, .. } = n_src_a
        .resident_proof_column(Some(&n_root))?
        .ok_or_else(|| vortex_err!("expected ProofColumn for clipped nullable_i32"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table");
    };
    let nc_a = n_tbl_a
        .proof_column(&null_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected NullCount column"))?;
    assert_eq!(
        nc_a.execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(0),
        "clipped zero-null page stays 0"
    );
    assert_eq!(
        nc_a.execute_scalar(1, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(5),
        "unclipped middle page keeps exact 5 nulls"
    );
    assert_eq!(
        nc_a.execute_scalar(2, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(16),
        "clipped all-null page projects to clip_len=16"
    );

    //    Window 40..60 clips partial-null page 1 -> NullCount must be NULL (unknown).
    let n_src_b =
        ParquetColumnZoneSource::new(Arc::new(full_rg_zone.window(40..60)), FieldOrdinal(1))
            .ok_or_else(|| vortex_err!("expected ParquetColumnZoneSource for partial clip"))?;
    let scandal::compile::evidence::ProofColumn::Table { table: n_tbl_b, .. } = n_src_b
        .resident_proof_column(Some(&n_root))?
        .ok_or_else(|| vortex_err!("expected ProofColumn for partial clipped page"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table");
    };
    let nc_b = n_tbl_b
        .proof_column(&null_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected NullCount column"))?;
    assert!(
        nc_b.execute_scalar(0, &mut ctx)?.is_null(),
        "clipped partial-null page must become NULL (unknown)"
    );

    // 3. Required column with omitted ColumnIndex.null_counts returns ConstantArray(0u64) both
    //    unclipped and clipped so IS NULL pruning stays intact!
    let r_dtype = schema_map
        .vortex_dtype()
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(2))
        .ok_or_else(|| vortex_err!("missing req_i32 dtype"))?;
    let r_root = BoundExpression::new_root(r_dtype);
    let r_src_full = ParquetColumnZoneSource::new(Arc::new(full_rg_zone.clone()), FieldOrdinal(2))
        .ok_or_else(|| vortex_err!("expected ParquetColumnZoneSource for req_i32"))?;
    let scandal::compile::evidence::ProofColumn::Table {
        table: r_tbl_full, ..
    } = r_src_full
        .resident_proof_column(Some(&r_root))?
        .ok_or_else(|| vortex_err!("expected ProofColumn for req_i32"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table");
    };
    let r_nc_full = r_tbl_full
        .proof_column(&null_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected Constant NullCount for req_i32"))?;
    assert!(r_nc_full.as_opt::<Constant>().is_some());
    for z in 0..3 {
        assert_eq!(
            r_nc_full
                .execute_scalar(z, &mut ctx)?
                .as_primitive()
                .typed_value::<u64>(),
            Some(0)
        );
    }

    let r_src_clip =
        ParquetColumnZoneSource::new(Arc::new(full_rg_zone.window(16..80)), FieldOrdinal(2))
            .ok_or_else(|| vortex_err!("expected clipped ParquetColumnZoneSource for req_i32"))?;
    let scandal::compile::evidence::ProofColumn::Table {
        table: r_tbl_clip, ..
    } = r_src_clip
        .resident_proof_column(Some(&r_root))?
        .ok_or_else(|| vortex_err!("expected clipped ProofColumn for req_i32"))?
    else {
        vortex_error::vortex_bail!("expected ProofColumn::Table");
    };
    let r_nc_clip = r_tbl_clip
        .proof_column(&null_fn, &mut ctx)?
        .ok_or_else(|| vortex_err!("expected clipped Constant NullCount for req_i32"))?;
    assert!(r_nc_clip.as_opt::<Constant>().is_some());
    assert_eq!(r_nc_clip.len(), 3);
    Ok(())
}

#[test]
fn dict_codes_leaf_absent_dict_inverted_offsets_and_data_only_fallback() -> VortexResult<()> {
    // 1. PageRangePlanner::plan_validated with locations=None, include_dictionary=false:
    let rows = RowSet::from_range(0..100);
    // Normal: dict_off=100 < data_off=250 < end=1000 -> skips dict, returns [250..1000].
    assert_eq!(
        PageRangePlanner::plan_validated(100..1000, 250, None, 100, &(0..100), &rows, false)?,
        vec![250..1000]
    );
    // Absent dict: chunk_start == data_off == 250 -> returns [250..1000].
    assert_eq!(
        PageRangePlanner::plan_validated(250..1000, 250, None, 100, &(0..100), &rows, false)?,
        vec![250..1000]
    );
    // Inverted offsets: data_off=100 < dict_off=500 -> validate_chunk_bounds yields 100..1000,
    // plan_validated must NOT invert/truncate and returns [100..1000].
    assert_eq!(
        PageRangePlanner::plan_validated(100..1000, 100, None, 100, &(0..100), &rows, false)?,
        vec![100..1000]
    );

    // 2. Write a real dictionary-encoded Parquet column with `dict_off < data_off`.
    let schema = Arc::new(Schema::new(vec![
        Field::new("dict_str", DataType::Utf8, false),
        Field::new("plain_i32", DataType::Int32, false),
    ]));
    let vals: Vec<String> = (0..128).map(|i| format!("entry_{}", i % 5)).collect();
    let ints: Vec<i32> = (0..128).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(
                vals.iter().map(|s| Some(s.as_str())),
            )),
            Arc::new(Int32Array::from(ints)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(true)
        .set_column_dictionary_enabled(ColumnPath::from("plain_i32"), false)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(raw);
    let file_len = bytes.len() as u64;

    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .parse_and_finish(&bytes)
        .map_err(pq_err)?;

    // 2a. Verify `plain_i32` (absent dictionary page) works with `try_new_data_only`.
    let plain_meta = metadata.row_group(0).column(1);
    assert!(plain_meta.dictionary_page_offset().is_none());
    let plain_bounds = PageRangePlanner::validate_chunk_bounds(plain_meta, file_len)?;
    let plain_reader = Arc::new(SparseChunkReader::from_contiguous(
        file_len,
        plain_bounds.start,
        bytes.slice(usize::try_from(plain_bounds.start)?..usize::try_from(plain_bounds.end)?),
    ));
    let mut plain_stream = SequentialPageStream::try_new_data_only(plain_reader, plain_meta, 128)?;
    let mut plain_rows = 0u64;
    while let Some(peek) = plain_stream.peek_next()? {
        assert!(!peek.is_dictionary);
        plain_rows += peek.num_rows;
        let _ = plain_stream.next_page()?;
    }
    assert_eq!(plain_rows, 128);

    // 2b. Verify `dict_str` (`dict_off < data_off`) when ONLY `data_page_offset..chunk_end`
    //     is provided (dictionary page NOT fetched!):
    //     - Fast path succeeds without touching dict bytes.
    //     - Fallback `SerializedPageReader` path ALSO succeeds without touching the unfetched
    //       dictionary offset!
    let dict_meta = metadata.row_group(0).column(0);
    let dict_off = u64::try_from(
        dict_meta
            .dictionary_page_offset()
            .ok_or_else(|| vortex_err!("expected dictionary_page_offset on dict_str"))?,
    )?;
    let data_off = u64::try_from(dict_meta.data_page_offset())?;
    let chunk_bounds = PageRangePlanner::validate_chunk_bounds(dict_meta, file_len)?;
    assert!(dict_off < data_off && data_off < chunk_bounds.end);

    let data_bytes = bytes.slice(usize::try_from(data_off)?..usize::try_from(chunk_bounds.end)?);
    let fast_reader = Arc::new(SparseChunkReader::from_contiguous(
        file_len, data_off, data_bytes,
    ));
    let mut fast_stream = SequentialPageStream::try_new_data_only(fast_reader, dict_meta, 128)?;
    assert!(matches!(fast_stream, SequentialPageStream::Fast(_)));
    let mut fast_rows = 0u64;
    while let Some(peek) = fast_stream.peek_next()? {
        assert!(!peek.is_dictionary);
        fast_rows += peek.num_rows;
        let _ = fast_stream.next_page()?;
    }
    assert_eq!(fast_rows, 128);

    // Provide ONLY the first data page (omitting both the dictionary page AND the tail bytes
    // after page 0) so `FastSequentialPageReader::try_new_for_range`'s full-chunk `slice_range`
    // fails and `SequentialPageStream::try_new_data_only` enters its scoped `SerializedPageReader`
    // fallback — verifying the fallback starts at `data_page_offset` instead of the unfetched dict!
    let full_with_oi = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .map_err(pq_err)?;
    let p0 = &full_with_oi
        .page_index()
        .and_then(|pi| pi.offset_index(0, 0))
        .ok_or_else(|| vortex_err!("missing offset index for dict_str"))?
        .page_locations()[0];
    let p0_start = u64::try_from(p0.offset)?;
    let p0_end = p0_start + u64::try_from(p0.compressed_page_size)?;
    assert_eq!(p0_start, data_off);
    assert!(p0_end < chunk_bounds.end);

    let fallback_reader = Arc::new(SparseChunkReader::from_slices(
        file_len,
        &[(
            p0_start..p0_end,
            bytes.slice(usize::try_from(p0_start)?..usize::try_from(p0_end)?),
        )],
    )?);
    let mut fb_stream = SequentialPageStream::try_new_data_only(fallback_reader, dict_meta, 128)?;
    assert!(matches!(fb_stream, SequentialPageStream::Fallback(_)));
    let first_peek = fb_stream
        .peek_next()?
        .ok_or_else(|| vortex_err!("expected first data page from fallback stream"))?;
    assert!(!first_peek.is_dictionary);
    assert_eq!(first_peek.num_rows, 64);
    let first_page = fb_stream
        .next_page()?
        .ok_or_else(|| vortex_err!("expected decoded first data page from fallback stream"))?;
    assert_eq!(first_page.num_values(), 64);

    // 2c. Inverted metadata (`data_page_offset < dict_page_offset`) stays bounded and valid.
    let inverted_meta = ColumnChunkMetaData::builder(dict_meta.column_descr_ptr())
        .set_compression(dict_meta.compression())
        .set_num_values(dict_meta.num_values())
        .set_data_page_offset(dict_off as i64)
        .set_dictionary_page_offset(Some(data_off as i64))
        .set_total_compressed_size(dict_meta.compressed_size())
        .set_total_uncompressed_size(dict_meta.uncompressed_size())
        .build()
        .map_err(pq_err)?;
    let inv_bounds = PageRangePlanner::validate_chunk_bounds(&inverted_meta, file_len)?;
    assert_eq!(inv_bounds.start, dict_off);
    assert_eq!(
        PageRangePlanner::data_only_range(inv_bounds.clone(), dict_off),
        inv_bounds
    );
    Ok(())
}

#[test]
fn shredded_pack_windowed_cached_dict_and_unfetched_prefix_pages() -> VortexResult<()> {
    // Dictionary-encoded `Struct<a: Utf8, b: Utf8>` with 4 data pages per leaf (64 rows/page,
    // 256 rows total) sharing a `SharedRowGroupDictCache` across Window 0 (`0..64`) and
    // Window 1 (`64..256`):
    // 1. Window 0 populates `shared_dicts` with cached dictionary `Page`s for both leaves.
    // 2. Window 1 (`window_range.start = 64 > 0`) decodes a fragmented bitmap touching alternating
    //    rows in page 1 (`64..128`) and page 3 (`192..256`) while skipping page 2 (`128..192`).
    //    Prefix page 0 (`0..64`) and gap page 2 (`128..192`) are NOT fetched, AND `shared_dicts`
    //    already caches both leaves' dictionary pages. `reads()` and `decode()` MUST agree on
    //    `use_selector_builder` so dictionary bytes remain fetched for `ParquetRecordBatchReaderBuilder`.
    // 3. Window 2 (`192..256`, small 64-row window at tail with cached dicts and unfetched prefix
    //    pages `0..192`) with a fragmented bitmap where `all_span_pages_loaded(192..256) == true`
    //    but `all_span_pages_loaded(0..256) == false`.
    let n = 256usize;
    let a_vals: Vec<String> = (0..n).map(|i| format!("alpha_{}", i % 7)).collect();
    let b_vals: Vec<String> = (0..n).map(|i| format!("beta_{}", i % 5)).collect();
    let struct_fields: Fields = vec![
        Field::new("a", DataType::Utf8, false),
        Field::new("b", DataType::Utf8, false),
    ]
    .into();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(struct_fields.clone()),
        false,
    )]));
    let s_arr = ArrowStructArray::new(
        struct_fields,
        vec![
            Arc::new(StringArray::from_iter(
                a_vals.iter().map(|s| Some(s.as_str())),
            )),
            Arc::new(StringArray::from_iter(
                b_vals.iter().map(|s| Some(s.as_str())),
            )),
        ],
        None,
    );
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(s_arr)])
        .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .set_dictionary_enabled(true)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(raw);
    let file_len = file_bytes.len() as u64;

    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );
    for leaf in 0..2 {
        assert!(
            metadata
                .row_group(0)
                .column(leaf)
                .dictionary_page_offset()
                .is_some(),
            "expected dictionary page on leaf {leaf}"
        );
    }

    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    let arrow_meta = ArrowReaderMetadata::try_new(Arc::clone(&metadata), ArrowReaderOptions::new())
        .map_err(pq_err)?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("windowed-cached-dict-shredded"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let root_dt = schema_map
        .vortex_dtype()
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(0))
        .ok_or_else(|| vortex_err!("missing root struct dtype"))?;
    let arrow_field = Arc::clone(&schema_map.arrow_schema().fields()[0]);
    let shared_dicts = Arc::new(crate::chunk::SharedRowGroupDictCache::new());

    let root_pack = ShreddedPack::new(
        obj_id,
        0,
        n as u64,
        0..n as u64,
        FieldOrdinal(0),
        0..2,
        arrow_meta,
        arrow_field,
        root_dt,
        true,
        session.clone(),
    )
    .with_file_len(file_len)
    .with_shared_dicts(Arc::clone(&shared_dicts));

    let decode_exact =
        |leaf: &dyn LeafNode, rows: &RowSet| -> VortexResult<vortex_array::ArrayRef> {
            let mut reqs = Vec::new();
            leaf.reads(rows, &scandal::plan::ReadBuffers::empty(), &mut reqs)?;
            let entries = reqs
                .into_iter()
                .map(|r| {
                    let range = r
                        .target
                        .read
                        .response_range(Some(file_len))
                        .ok_or_else(|| vortex_err!("missing range"))?;
                    let s = usize::try_from(range.start)?;
                    let e = usize::try_from(range.end)?;
                    Ok((
                        r.target,
                        BufferHandle::new_host(ByteBuffer::from(file_bytes.slice(s..e))),
                    ))
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let bufs = ReadBuffers::from_entries(entries);
            let mut col_cache = scandal::ColumnCache::new();
            let mut decode_cx = DecodeContext::new(&mut col_cache);
            leaf.decode(rows, &bufs, &mut decode_cx)
        };

    // 1. Decode Window 0 (`0..64`) to warm `shared_dicts` for both leaves.
    let win0 = root_pack
        .slice_window(0..64)
        .ok_or_else(|| vortex_err!("expected win0"))?;
    let _ = decode_exact(win0.as_ref(), &RowSet::from_range(0..64))?;
    for leaf in 0..2 {
        assert!(
            shared_dicts.column(leaf).page.get().is_some(),
            "Window 0 must populate shared_dicts cache for leaf {leaf}"
        );
    }

    // 2. Window 1 (`64..256`): fragmented bitmap touching page 1 (`64..128`) and page 3 (`192..256`),
    //    skipping gap page 2 (`128..192`), with prefix page 0 (`0..64`) unloaded AND cached dicts!
    let win1 = root_pack
        .slice_window(64..256)
        .ok_or_else(|| vortex_err!("expected win1"))?;
    let mut bits1 = BitBufferMut::new_unset(192);
    let mut expected_rg_rows1 = Vec::new();
    for local_r in (0..64).step_by(2).chain((128..192).step_by(2)) {
        bits1.set(local_r);
        expected_rg_rows1.push(64 + local_r);
    }
    let rows1 = RowSet::from_mask(0, vortex_mask::Mask::from_buffer(bits1.freeze()))?;
    let out1 = decode_exact(win1.as_ref(), &rows1)?;
    let mut ctx = session.create_execution_ctx();
    let s1 = out1.execute::<StructArray>(&mut ctx)?;
    let a1 = s1
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    let b1 = s1
        .unmasked_field(1)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(a1.len(), expected_rg_rows1.len());
    for (i, &rg_r) in expected_rg_rows1.iter().enumerate() {
        assert_eq!(a1.bytes_at(i).as_slice(), a_vals[rg_r].as_bytes());
        assert_eq!(b1.bytes_at(i).as_slice(), b_vals[rg_r].as_bytes());
    }

    // 3. Window 2 (`192..256`): fragmented bitmap within page 3 only (prefix pages `0..192`
    //    unfetched, cached dicts present, `all_span_pages_loaded(192..256) == true` while
    //    `all_span_pages_loaded(0..256) == false`).
    let win2 = root_pack
        .slice_window(192..256)
        .ok_or_else(|| vortex_err!("expected win2"))?;
    let mut bits2 = BitBufferMut::new_unset(64);
    let mut expected_rg_rows2 = Vec::new();
    for local_r in (0..64).step_by(2) {
        bits2.set(local_r);
        expected_rg_rows2.push(192 + local_r);
    }
    let rows2 = RowSet::from_mask(0, vortex_mask::Mask::from_buffer(bits2.freeze()))?;
    let out2 = decode_exact(win2.as_ref(), &rows2)?;
    let s2 = out2.execute::<StructArray>(&mut ctx)?;
    let a2 = s2
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    let b2 = s2
        .unmasked_field(1)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(a2.len(), expected_rg_rows2.len());
    for (i, &rg_r) in expected_rg_rows2.iter().enumerate() {
        assert_eq!(a2.bytes_at(i).as_slice(), a_vals[rg_r].as_bytes());
        assert_eq!(b2.bytes_at(i).as_slice(), b_vals[rg_r].as_bytes());
    }
    Ok(())
}

mod mixed_dictionary;
mod nested;
mod old_decimals;
#[cfg(feature = "probe")]
mod parquet_sorted_probe_e2e;
mod partial_satisfaction_e2e;
mod prop_parquet_dremel;
mod review_regressions;
mod snapshot_reuse;

use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{
    Date32Array, Decimal128Array, Float64Array, Int8Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::basic::{ColumnOrder, Compression, Encoding};
use parquet::data_type::{Int96, Int96Type};
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::statistics::Statistics;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::{ColumnPath, SchemaDescriptor};
use rustc_hash::FxHashSet;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    DecimalArray, ExtensionArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::scalar::PValue;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::stats::ParquetColumnZoneSource;
use scandal::io::{ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, ColumnSelection, CompareOperator, FieldMask, FieldOrdinal, FloatOrder,
    IndexEvidence, IoContext, MetadataRequest, PartitionSequence, Plan, ReadPreview, RowSet,
    ScalarCompareMode, SecondaryIndex, SeekGranularity, ValueBound, ZoneSelection, ZoneSource,
    bound, masks_for_indices,
};

use crate::metadata::pq_err;
use crate::pages::decompress::PageRangePlanner;
use crate::{
    ParquetBloomStore, ParquetFile, ParquetIoPump, ParquetMetadataLoader, ParquetPlanBuilder,
    ParquetSchemaMap, ParquetSession, ParquetStatsExtractor, ParquetZoneSource,
    is_all_dictionary_encoded,
};
use scandal::operator::scan::ScanRequest;

/// Drives an async sans-IO future to completion against an in-memory `Bytes` buffer via `ParquetIoPump`.
pub(super) fn run_sans_io<T, F: Future<Output = VortexResult<T>>>(
    scheduler: &IoScheduler,
    file_bytes: &Bytes,
    fut: F,
) -> VortexResult<(T, usize, u64)> {
    let mut pinned = Box::pin(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut total_gets = 0usize;
    let mut total_bytes = 0u64;
    for _ in 0..1024 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return Ok((res?, total_gets, total_bytes)),
            Poll::Pending => {
                let (g, b) = ParquetIoPump::pump_in_memory(scheduler, file_bytes);
                total_gets += g;
                total_bytes += b;
            }
        }
    }
    vortex_bail!("Sans-IO future did not resolve within 1024 pump steps")
}

#[test]
fn two_phase_metadata_prunes_row_groups_and_skips_unneeded_page_indexes() -> VortexResult<()> {
    // Build 3 row groups of 100 rows each: RG0=[0..100), RG1=[1000..1100), RG2=[2000..2100),
    // with 3 columns (c0 filter, c1 projected, c2 unprojected heavy string).
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
        Field::new("unused_heavy", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .set_data_page_row_count_limit(25)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    for base in [0_i32, 1000, 2000] {
        let k = Int32Array::from_iter_values(base..base + 100);
        let v = Int32Array::from_iter_values((base..base + 100).map(|x| x * 2));
        let s = StringArray::from_iter_values((0..100).map(|i| format!("payload_{base}_{i:064}")));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(k), Arc::new(v), Arc::new(s)],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(pq_err)?;
    }
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-two-phase"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let session = ParquetSession::new();

    // Filter: k >= 950 && k <= 1200 -> ONLY RowGroup 1 survives! Project ONLY col 1 (`v`).
    let root_dt = DType::struct_(
        [
            ("k", DType::Primitive(PType::I32, Nullability::NonNullable)),
            ("v", DType::Primitive(PType::I32, Nullability::NonNullable)),
            ("unused_heavy", DType::Utf8(Nullability::NonNullable)),
        ],
        Nullability::NonNullable,
    );
    let pred = bound::and(
        bound::gt_eq(bound::col("k", root_dt.clone()), bound::lit(950_i32)),
        bound::lt_eq(bound::col("k", root_dt.clone()), bound::lit(1200_i32)),
    );
    let proj_cols = ColumnSelection::from_indices(vec![FieldOrdinal(1)]);
    let request = ScanRequest::project_columns(&root_dt, Some(pred), proj_cols.clone())?;

    let loader = ParquetMetadataLoader::new(obj_id, file_len).with_tail_prefetch(0);
    let mut node_io = IoContext::new(&scope, &mut io_sess);
    let ((meta, map, surviving), _gets, _bytes) = run_sans_io(
        &scheduler,
        &file_bytes,
        loader.load_pruned(
            &proj_cols,
            request.for_expansion(&session).open_conjuncts(),
            &session,
            &mut node_io,
        ),
    )?;

    assert_eq!(
        surviving,
        vec![1],
        "Only RowGroup 1 should survive min/max pruning"
    );
    let pi = meta
        .page_index()
        .ok_or_else(|| vortex_err!("Expected selective PageIndex"))?;

    // RG 0 & RG 2 must NOT have any loaded ColumnIndex or OffsetIndex!
    assert!(pi.column_index(0, 0).is_none());
    assert!(pi.offset_index(0, 1).is_none());
    assert!(pi.column_index(2, 0).is_none());
    // Unprojected col 2 (`unused_heavy`) in surviving RG 1 must NOT have ColumnIndex or OffsetIndex!
    assert!(pi.column_index(1, 2).is_none());
    assert!(pi.offset_index(1, 2).is_none());
    // Surviving RG 1 has ColumnIndex for filter col 0 and OffsetIndex for cols 0 & 1!
    assert!(pi.column_index(1, 0).is_some());
    assert!(pi.offset_index(1, 0).is_some());
    assert!(pi.offset_index(1, 1).is_some());

    // The same metadata is fully seekable only for the bound projection.
    for (cols, expected) in [
        (proj_cols, SeekGranularity::Row),
        (ColumnSelection::all(), SeekGranularity::RowGroup),
    ] {
        let plan = ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_file_len(file_len)
            .with_surviving_row_groups(surviving.clone())
            .with_projected_cols(cols)
            .build_with_schema_map(Arc::clone(&meta), map.clone())?;
        let Plan::Zoned { data, .. } = plan.without_indexes() else {
            vortex_bail!("expected one surviving zoned group")
        };
        let Plan::Struct { fields, .. } = data.as_ref() else {
            vortex_bail!("expected group fields")
        };
        assert_eq!(fields.seek_granularity(), Some(expected));
    }

    Ok(())
}

#[test]
fn statistics_converter_gotchas_and_ieee754_float_pruning_without_nan_count() -> VortexResult<()> {
    // 1. Guard 4: Empty `OffsetIndex` must return `None` without panicking (`last().unwrap()`).
    let empty_oi = OffsetIndexMetaData {
        page_locations: Vec::new(),
        unencoded_byte_array_data_bytes: None,
    };
    assert!(ParquetStatsExtractor::compute_page_row_ranges(&empty_oi, 100).is_none());

    // 2. Write a Parquet file with:
    //    - col 0 (`f_pos_zero`): [+0.0, 5.0] (no nan_count / or omitted null_count if disabled)
    //    - col 1 (`f_with_nan`): [1.0, f64::NAN, 3.0]
    //    - col 2 (`f_clean`): [10.0, 20.0]
    let schema = Arc::new(Schema::new(vec![
        Field::new("f_pos_zero", DataType::Float64, true),
        Field::new("f_with_nan", DataType::Float64, true),
        Field::new("f_clean", DataType::Float64, false),
    ]));
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(vec![
                Some(0.0_f64),
                Some(2.5_f64),
                Some(5.0_f64),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(1.0_f64),
                Some(f64::NAN),
                Some(3.0_f64),
            ])),
            Arc::new(Float64Array::from(vec![10.0_f64, 20.0_f64, 15.0_f64])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(buf);

    let raw_meta = ParquetMetaDataReader::new()
        .parse_and_finish(&file_bytes)
        .map_err(pq_err)?;

    // Craft custom metadata testing:
    // - omitted `null_count` (`None` -> must stay `None`, NOT `Some(0)`!),
    // - omitted `nan_count` (`None` -> `FloatOrder::Ieee754` STILL prunes `f_clean < 5.0`!),
    // - `is_min_max_deprecated() == true` (`old_format = true` -> suppressed!),
    // - `NaN` min bound -> suppressed!
    let mut rg_builder = raw_meta.row_group(0).clone().into_builder();
    // Col 0: `+0.0` min, omitted null_count, omitted nan_count
    let c0_descr = raw_meta.row_group(0).column(0).column_descr_ptr();
    let c0_stats = Statistics::double(Some(0.0_f64), Some(5.0_f64), None, None, false);
    let c0_meta = raw_meta
        .row_group(0)
        .column(0)
        .clone()
        .into_builder()
        .set_statistics(c0_stats)
        .build()
        .map_err(pq_err)?;

    // Col 1: corrupt `NaN` min bound
    let c1_stats = Statistics::double(Some(f64::NAN), Some(3.0_f64), None, Some(0), false);
    let c1_meta = raw_meta
        .row_group(0)
        .column(1)
        .clone()
        .into_builder()
        .set_statistics(c1_stats)
        .build()
        .map_err(pq_err)?;

    // Col 2: `[10.0, 20.0]` with `nan_count = None` (simulating writers omitting `nan_count`)
    let c2_stats = Statistics::double(Some(10.0_f64), Some(20.0_f64), None, Some(0), false);
    let c2_meta = raw_meta
        .row_group(0)
        .column(2)
        .clone()
        .into_builder()
        .set_statistics(c2_stats)
        .build()
        .map_err(pq_err)?;
    let _ = c0_descr;

    rg_builder = rg_builder.set_column_metadata(vec![c0_meta, c1_meta, c2_meta]);
    let patched_rg = rg_builder.build().map_err(pq_err)?;
    let patched_meta = Arc::new(
        raw_meta
            .clone()
            .into_builder()
            .set_row_groups(vec![patched_rg])
            .build(),
    );

    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&patched_meta, ArrowReaderOptions::new(), &session)?;

    let st0 = ParquetStatsExtractor::extract_row_group_stats(
        &patched_meta,
        &schema_map,
        FieldOrdinal(0),
        &session,
    )?
    .ok_or_else(|| vortex_err!("missing st0"))?;
    // Gotcha 1 verified: missing null_count stays `None`, NOT `Some(0)`!
    assert_eq!(st0[0].null_count, None);
    // Signed-zero widening verified: `+0.0` min widened to `-0.0`!
    let min_bits = st0[0]
        .min
        .as_ref()
        .and_then(|s| s.as_primitive_opt()?.pvalue())
        .and_then(|p| match p {
            PValue::F64(v) => Some(v.to_bits()),
            _ => None,
        });
    assert_eq!(min_bits, Some((-0.0_f64).to_bits()));

    // NaN bound rejection verified:
    let st1 = ParquetStatsExtractor::extract_row_group_stats(
        &patched_meta,
        &schema_map,
        FieldOrdinal(1),
        &session,
    )?
    .ok_or_else(|| vortex_err!("missing st1"))?;
    assert!(st1[0].min.is_none() && st1[0].max.is_none());

    // IEEE-754 `FloatOrder::Ieee754` pruning WITHOUT `NanCount` verified (`f_clean < 5.0` falsifies `[10.0, 20.0]`)!
    let st2 = ParquetStatsExtractor::extract_row_group_stats(
        &patched_meta,
        &schema_map,
        FieldOrdinal(2),
        &session,
    )?
    .ok_or_else(|| vortex_err!("missing st2"))?;
    assert_eq!(st2[0].nan_count, None);
    let root_dt = schema_map.vortex_dtype().clone();
    let float_lt_pred = bound::compare_with_mode(
        CompareOperator::Lt,
        ScalarCompareMode::new(FloatOrder::Ieee754),
        bound::col("f_clean", root_dt.clone()),
        bound::lit(5.0_f64),
    );
    let request_flt =
        ScanRequest::project_columns(&root_dt, Some(float_lt_pred), ColumnSelection::all())?;
    let surv = ParquetStatsExtractor::prune_row_groups(
        &patched_meta,
        &schema_map,
        request_flt.for_expansion(&session).open_conjuncts(),
        &session,
    )?;
    assert!(
        surv.is_empty(),
        "IEEE-754 FloatOrder::Ieee754 must prune [10.0, 20.0] on < 5.0 even without NanCount!"
    );

    // Deprecated v1 stats (`old_format = true`) and `ColumnOrder::UNDEFINED` on BYTE_ARRAY must be suppressed!
    let dep_stats = Statistics::double(Some(10.0), Some(20.0), None, Some(0), true);
    let dep_c2 = raw_meta
        .row_group(0)
        .column(2)
        .clone()
        .into_builder()
        .set_statistics(dep_stats)
        .build()
        .map_err(pq_err)?;
    let dep_rg = raw_meta
        .row_group(0)
        .clone()
        .into_builder()
        .set_column_metadata(vec![
            raw_meta.row_group(0).column(0).clone(),
            raw_meta.row_group(0).column(1).clone(),
            dep_c2,
        ])
        .build()
        .map_err(pq_err)?;
    let dep_meta = Arc::new(raw_meta.into_builder().set_row_groups(vec![dep_rg]).build());
    let st_dep = ParquetStatsExtractor::extract_row_group_stats(
        &dep_meta,
        &schema_map,
        FieldOrdinal(2),
        &session,
    )?
    .ok_or_else(|| vortex_err!("missing st_dep"))?;
    assert!(st_dep[0].min.is_none() && !st_dep[0].is_exact);

    let ba_schema =
        parse_message_type("message m { OPTIONAL BYTE_ARRAY s (UTF8); }").map_err(pq_err)?;
    let ba_descr = SchemaDescriptor::new(Arc::new(ba_schema));
    assert!(
        !ParquetStatsExtractor::is_column_order_sound(
            ba_descr.column(0).as_ref(),
            Some(ColumnOrder::UNDEFINED)
        ),
        "BYTE_ARRAY with ColumnOrder::UNDEFINED must be rejected"
    );
    Ok(())
}

#[test]
fn bloom_filter_1rtt_and_2rtt_arrow_sbbf_and_signed_zero_pruning() -> VortexResult<()> {
    // Test logical `Int8` stored physically as `INT32` + `Float64` `-0.0` signed-zero safety!
    let schema = Arc::new(Schema::new(vec![
        Field::new("tiny", DataType::Int8, false),
        Field::new("flt", DataType::Float64, false),
    ]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int8Array::from(vec![10_i8, 20_i8, 30_i8])),
            Arc::new(Float64Array::from(vec![-0.0_f64, 42.0_f64, 99.0_f64])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);

    let meta_1rtt = Arc::new(
        ParquetMetaDataReader::new()
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );
    // Build a 2-RTT variant with `bloom_filter_length = None` to exercise `SbbfPushDecoder` header->bitset!
    let c0_no_len = meta_1rtt
        .row_group(0)
        .column(0)
        .clone()
        .into_builder()
        .set_bloom_filter_length(None)
        .build()
        .map_err(pq_err)?;
    let rg_2rtt = meta_1rtt
        .row_group(0)
        .clone()
        .into_builder()
        .set_column_metadata(vec![c0_no_len, meta_1rtt.row_group(0).column(1).clone()])
        .build()
        .map_err(pq_err)?;
    let meta_2rtt = Arc::new(
        (*meta_1rtt)
            .clone()
            .into_builder()
            .set_row_groups(vec![rg_2rtt])
            .build(),
    );

    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&meta_2rtt, ArrowReaderOptions::new(), &session)?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-bloom"),
        16,
        None,
        Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
    ));
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let bloom_store = Arc::new(ParquetBloomStore::new(obj_id, Arc::clone(&meta_2rtt)));
    let root_dt = schema_map.vortex_dtype().clone();
    let zone_src =
        ParquetZoneSource::new(0, Arc::clone(&meta_2rtt), schema_map, session, bloom_store);

    // `tiny == 25` sits INSIDE min..max `[10, 30]`, so min/max CANNOT prune it — ONLY 2-RTT `ArrowSbbf` prunes it!
    let eq_absent = bound::eq(bound::col("tiny", root_dt.clone()), bound::lit(25_i8));
    let bound_absent = zone_src
        .bind_index(&eq_absent)
        .ok_or_else(|| vortex_err!("expected bound bloom index"))?;
    let mut node_io = IoContext::new(&scope, &mut io_sess);
    let (answer, gets, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        bound_absent.eval(0..3, &mut node_io),
    )?;
    assert_eq!(
        answer,
        IndexEvidence::Candidates(RowSet::empty()),
        "Bloom filter must prune in-range missing value 25"
    );
    assert_eq!(
        gets, 2,
        "Missing bloom_filter_length must complete in 2-RTT header+bitset reads"
    );

    // `flt == +0.0` (FloatOrder::Ieee754) MUST NOT prune a chunk containing `-0.0`!
    let eq_pos_zero = bound::compare_with_mode(
        CompareOperator::Eq,
        ScalarCompareMode::new(FloatOrder::Ieee754),
        bound::col("flt", root_dt),
        bound::lit(0.0_f64),
    );
    let bound_pos_zero = zone_src
        .bind_index(&eq_pos_zero)
        .ok_or_else(|| vortex_err!("expected bound bloom index"))?;
    let mut node_io2 = IoContext::new(&scope, &mut io_sess);
    let (answer, gets, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        bound_pos_zero.eval(0..3, &mut node_io2),
    )?;
    assert_eq!(gets, 1, "A known filter length needs only one read");
    assert_eq!(
        answer,
        IndexEvidence::Unknown,
        "Bloom filter must check both +0.0 and -0.0 under FloatOrder::Ieee754!"
    );
    Ok(())
}

#[test]
fn r18_dict_gate_zero_codes_io_and_eager_special_encodings() -> VortexResult<()> {
    // Test:
    // - col 0 (`pure_dict`): low-cardinality strings -> 100% dict pages -> `Plan::Dict` (`0` data-page I/O on `values`!)
    // - col 1 (`mixed_dict_fallback`): tiny 64B dict cap -> switches dict->PLAIN mid-chunk -> MUST NOT lower to `Plan::Dict`!
    // - col 2 (`delta_i32`): `DELTA_BINARY_PACKED`
    // - col 3 (`bss_f64`): `BYTE_STREAM_SPLIT`
    // - col 4 (`be_dec`): BE `FIXED_LEN_BYTE_ARRAY` Decimal128(18, 4)
    // - col 5 (`nullable_plain`): nullable `PLAIN` Int32
    let schema = Arc::new(Schema::new(vec![
        Field::new("pure_dict", DataType::Utf8, false),
        Field::new("mixed_dict_fallback", DataType::Utf8, false),
        Field::new("delta_i32", DataType::Int32, false),
        Field::new("bss_f64", DataType::Float64, false),
        Field::new("be_dec", DataType::Decimal128(18, 4), false),
        Field::new("nullable_plain", DataType::Int32, true),
        Field::new("compact", DataType::Int32, false),
        Field::new("nullable_dict", DataType::Int32, true),
        Field::new("hinted_dict", DataType::Int32, true),
        Field::new("narrow", DataType::Int8, false),
        Field::new("amount", DataType::Decimal128(18, 2), false),
        Field::new("day", DataType::Date32, false),
        Field::new("key", DataType::Int64, false),
        Field::new("distinct_key", DataType::Int64, false),
    ]));

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(32)
        .set_column_dictionary_enabled("pure_dict".into(), true)
        .set_column_dictionary_enabled("mixed_dict_fallback".into(), true)
        .set_dictionary_page_size_limit(64)
        .set_column_dictionary_page_size_limit("key".into(), 1024)
        .set_column_dictionary_page_size_limit("distinct_key".into(), 2048)
        .set_column_dictionary_enabled("delta_i32".into(), false)
        .set_column_encoding("delta_i32".into(), Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled("bss_f64".into(), false)
        .set_column_encoding("bss_f64".into(), Encoding::BYTE_STREAM_SPLIT)
        .set_column_dictionary_enabled("be_dec".into(), false)
        .set_column_dictionary_enabled("nullable_plain".into(), false)
        .set_column_encoding("nullable_plain".into(), Encoding::PLAIN)
        .build();

    let n = 128usize;
    let pure_dict =
        StringArray::from_iter_values((0..n).map(|i| if i % 2 == 0 { "A" } else { "B" }));
    let mixed_dict =
        StringArray::from_iter_values((0..n).map(|i| format!("unique_long_string_entry_{i:032}")));
    let delta_i32 = Int32Array::from_iter_values((0..128_i32).map(|i| i * 3 - 50));
    let bss_f64 = Float64Array::from_iter_values(
        (0..n).map(|i| f64::from(u32::try_from(i).unwrap_or(0)) * 1.25),
    );
    let be_dec = Decimal128Array::from_iter_values((0..128_i128).map(|i| i * 10_005))
        .with_precision_and_scale(18, 4)
        .map_err(|e| vortex_err!("{e}"))?;
    let nullable_plain = Int32Array::from_iter((0..128_i32).map(|i| (i % 3 != 0).then_some(i)));

    let compact = Int32Array::from_iter_values((0..128_i32).map(|i| i % 3));
    let nullable_dict = Int32Array::from_iter((0..128_i32).map(|i| (i % 3 != 0).then_some(i % 3)));

    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(pure_dict),
            Arc::new(mixed_dict),
            Arc::new(delta_i32),
            Arc::new(bss_f64),
            Arc::new(be_dec),
            Arc::new(nullable_plain),
            Arc::new(compact),
            Arc::new(nullable_dict.clone()),
            Arc::new(nullable_dict),
            Arc::new(Int8Array::from_iter_values(
                (0..128).map(|i| i8::from(i % 2 == 0)),
            )),
            Arc::new(
                Decimal128Array::from_iter_values((0..128_i128).map(|i| i % 3 - 1))
                    .with_precision_and_scale(18, 2)
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
            Arc::new(Date32Array::from_iter_values((0..128).map(|i| i % 3 - 1))),
            Arc::new(Int64Array::from_iter_values(
                (0..128).map(|i| (1_i64 << 40) + i % 64),
            )),
            Arc::new(Int64Array::from_iter_values(0_i64..128)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(buf);

    for indexed in [false, true] {
        for random_access in [false, true] {
            check_r18_scan(&file_bytes, indexed, random_access)?;
        }
    }
    Ok(())
}

fn check_r18_scan(file_bytes: &Bytes, indexed: bool, random_access: bool) -> VortexResult<()> {
    let (policy, granularity) = if indexed {
        (PageIndexPolicy::Required, SeekGranularity::Row)
    } else {
        (PageIndexPolicy::Skip, SeekGranularity::RowGroup)
    };
    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(policy)
            .parse_and_finish(file_bytes)
            .map_err(pq_err)?,
    );

    assert!(is_all_dictionary_encoded(meta.row_group(0).column(0)));
    assert!(
        !is_all_dictionary_encoded(meta.row_group(0).column(1)),
        "Dict->PLAIN fallback chunk MUST NOT report 100% dict!"
    );

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-r18"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
    ));
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let mut request =
        ScanRequest::project_columns(schema_map.vortex_dtype(), None, ColumnSelection::all())?;
    request.hints.dict_cols = vec![FieldOrdinal(1), FieldOrdinal(8)];
    request.hints.random_access = random_access;
    if !indexed {
        request.hints.dict_cols.push(FieldOrdinal(0));
    }
    let plan = ParquetPlanBuilder::new(session.clone(), obj_id)
        .with_dictionary_columns(&request.for_expansion(&session))
        .build_with_schema_map(Arc::clone(&meta), schema_map)?;

    // Inspect lowered fields in `Plan::Zoned -> Plan::Struct`:
    let Plan::Zoned { data, .. } = plan.without_indexes() else {
        vortex_bail!("Expected Plan::Zoned");
    };
    let Plan::Struct { fields, .. } = data.as_ref() else {
        vortex_bail!("Expected Plan::Struct");
    };
    let rows = RowSet::from_range(0..data.row_domain().estimated_rows());
    assert!(matches!(
        fields.preview_reads(FieldOrdinal(0), data.row_domain().estimated_rows(), &rows),
        Some(ReadPreview::Estimate(reads)) if !reads.is_empty()
    ));
    assert!(fields.resident_field_plan(FieldOrdinal(0)).is_none());
    let all_fields = fields.field_plans(&[FieldMask::All])?;

    fn physical(plan: &Plan) -> &Plan {
        match plan {
            Plan::Zoned { data, .. } => data,
            _ => plan,
        }
    }

    // Field 0 (`pure_dict`) MUST be `Plan::Dict`, and decoding `values` alone reads ONLY the dict page (< data_page_offset)!
    let Plan::Dict { values, codes, .. } = physical(&all_fields[0].1) else {
        vortex_bail!("Expected Plan::Dict for pure_dict");
    };
    let Plan::Leaf(val_leaf) = values.as_ref() else {
        vortex_bail!("Expected values Leaf");
    };
    let Plan::Leaf(codes_leaf) = codes.as_ref() else {
        vortex_bail!("Expected codes Leaf");
    };
    assert_eq!(codes_leaf.seekable_granularity(), granularity);
    let mut dict_reqs = Vec::new();
    val_leaf.reads(
        &RowSet::from_range(0..1),
        &scandal::plan::ReadBuffers::empty(),
        &mut dict_reqs,
    )?;
    assert_eq!(dict_reqs.len(), 1);
    let data_off = u64::try_from(meta.row_group(0).column(0).data_page_offset()).unwrap_or(0);
    if let ByteRead::Range {
        byte_offset: offset,
        len_bytes: len,
        ..
    } = dict_reqs[0].target.read
    {
        assert_eq!(
            offset + u64::from(len),
            data_off,
            "Values leaf must read ZERO data-page bytes!"
        );
    }

    // Fields 1..5 always decode eagerly.
    for (idx, (_, field_plan)) in all_fields.iter().enumerate().take(6).skip(1) {
        let Plan::Leaf(leaf) = physical(field_plan) else {
            vortex_bail!("Expected Plan::Leaf for col {idx}");
        };
        assert_eq!(leaf.seekable_granularity(), granularity);
    }

    // Unhinted fixed-width numeric/decimal/date projections stay single-leaf `Plan::Leaf`
    // during normal scans (`!random_access`) to avoid 2-leaf `Plan::Dict` + `take()` flattening,
    // while `random_access` point lookups with independent page offsets still share dictionaries.
    assert_eq!(
        matches!(physical(&all_fields[6].1), Plan::Dict { .. }),
        indexed && random_access
    );
    let group = meta.row_group(0);
    let rows = group.num_rows();
    assert!(group.column(11).uncompressed_size() < 4 * rows);
    assert!((4 * rows + 1..=8 * rows).contains(&group.column(12).uncompressed_size()));
    for idx in [11, 12] {
        assert!(is_all_dictionary_encoded(group.column(idx)));
        assert_eq!(
            matches!(physical(&all_fields[idx].1), Plan::Dict { .. }),
            indexed && random_access,
            "column {idx}, indexed={indexed}, random_access={random_access}"
        );
    }
    assert!(is_all_dictionary_encoded(meta.row_group(0).column(10)));
    assert_eq!(
        matches!(physical(&all_fields[10].1), Plan::Dict { .. }),
        indexed && random_access
    );
    assert!(is_all_dictionary_encoded(meta.row_group(0).column(9)));
    assert!(matches!(physical(&all_fields[9].1), Plan::Leaf(_)));
    assert!(matches!(physical(&all_fields[7].1), Plan::Leaf(_)));
    assert!(matches!(physical(&all_fields[8].1), Plan::Dict { .. }));

    // With one value per row, a flat scan is smaller. Only a point lookup
    // with separate page reads should share this unhinted dictionary.
    let distinct = group.column(13);
    assert!(is_all_dictionary_encoded(distinct));
    assert!(distinct.uncompressed_size() > 8 * rows);
    assert_eq!(
        matches!(physical(&all_fields[13].1), Plan::Dict { .. }),
        indexed && random_access
    );

    // Run a full 4-worker scan over all columns.
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
    let mut ctx = session.create_execution_ctx();
    let mut emitted = Vec::new();
    let mut keys = Vec::new();
    let mut distinct_keys = Vec::new();
    loop {
        let mut all_done = true;
        for w in &mut workers {
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    all_done = false;
                }
                ScanWorkerProgress::Batch(arr) => {
                    let fields = arr.execute::<StructArray>(&mut ctx)?;
                    let compact = fields
                        .unmasked_field(6)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    let amount = fields.unmasked_field(10);
                    assert_eq!(
                        amount.dtype(),
                        &DType::Decimal(DecimalDType::new(18, 2), Nullability::NonNullable)
                    );
                    let amount = amount.clone().execute::<DecimalArray>(&mut ctx)?;
                    assert!(
                        amount
                            .buffer::<i64>()
                            .iter()
                            .copied()
                            .eq(compact.as_slice::<i32>().iter().map(|&n| i64::from(n) - 1))
                    );
                    let day = fields
                        .unmasked_field(11)
                        .clone()
                        .execute::<ExtensionArray>(&mut ctx)?;
                    let days = day
                        .storage_array()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    assert!(
                        days.as_slice::<i32>()
                            .iter()
                            .copied()
                            .eq(compact.as_slice::<i32>().iter().map(|&n| n - 1))
                    );
                    let key = fields
                        .unmasked_field(12)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    keys.extend_from_slice(key.as_slice::<i64>());
                    let distinct = fields
                        .unmasked_field(13)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    distinct_keys.extend_from_slice(distinct.as_slice::<i64>());
                    emitted.extend_from_slice(compact.as_slice::<i32>());
                    all_done = false;
                }
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                    all_done = false;
                }
                ScanWorkerProgress::Done => {}
            }
        }
        let _ = ParquetIoPump::pump_in_memory(&scheduler, file_bytes);
        if all_done {
            break;
        }
    }
    assert!(
        keys.into_iter()
            .eq((0..128).map(|i| (1_i64 << 40) + i % 64))
    );
    assert!(distinct_keys.into_iter().eq(0_i64..128));
    assert_eq!(emitted, (0..128).map(|i| i % 3).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn eager_int96_timestamp_decode() -> VortexResult<()> {
    // Write a genuine legacy Parquet INT96 column via `SerializedFileWriter` and verify eager decode!
    let msg = "message schema { REQUIRED INT96 ts; }";
    let schema_type = Arc::new(parse_message_type(msg).map_err(pq_err)?);
    let props = Arc::new(WriterProperties::builder().build());
    let mut out = Vec::new();
    let mut file_writer =
        SerializedFileWriter::new(&mut out, schema_type, props).map_err(pq_err)?;
    {
        let mut rg = file_writer.next_row_group().map_err(pq_err)?;
        if let Some(mut col) = rg.next_column().map_err(pq_err)? {
            // Julian day 2440588 = 1970-01-01 + nanos
            let mut v1 = Int96::new();
            v1.set_data(1_000_000, 0, 2_440_588);
            let mut v2 = Int96::new();
            v2.set_data(2_000_000, 0, 2_440_588);
            col.typed::<Int96Type>()
                .write_batch(&[v1, v2], None, None)
                .map_err(pq_err)?;
            col.close().map_err(pq_err)?;
        }
        rg.close().map_err(pq_err)?;
    }
    file_writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);

    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-int96"),
        4,
        None,
        Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
    ));
    let plan = ParquetPlanBuilder::with_default_session(obj_id).build(meta)?;
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut total = 0usize;
    for _ in 0..16 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => total += arr.len(),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
            }
        }
    }
    assert_eq!(total, 2);
    Ok(())
}

#[test]
fn native_column_zones_footer_and_page_range_coalescing() -> VortexResult<()> {
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("metric", DataType::Int32, false),
        Field::new("comment", DataType::Utf8, false),
    ]));
    let n = 200usize;
    let keys: Vec<i32> = (0..n).map(|i| i32::try_from(i).unwrap_or(0)).collect();
    let metrics: Vec<i32> = (0..n)
        .map(|i| i32::try_from(1_000 + i * 3).unwrap_or(0))
        .collect();
    let comments: Vec<String> = (0..n)
        .map(|i| format!("long_unreferenced_comment_payload_{i:04}_padding_xxxx"))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(Int32Array::from(keys)),
            Arc::new(Int32Array::from(metrics)),
            Arc::new(StringArray::from(comments)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    // Small byte page limit on `comment` splits `comment` into many pages while `key`/`metric` stay 2 pages.
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_write_batch_size(50)
        .set_column_data_page_size_limit(ColumnPath::from("comment"), 128)
        .set_data_page_row_count_limit(100)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(buf);

    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let obj_id = ObjectIdentity::unique("pq-scoped-zones");
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let reg_id = scheduler.register(ObjectSpec::new(
        obj_id,
        4,
        None,
        Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
    ));
    let bloom_store = Arc::new(ParquetBloomStore::new(reg_id, Arc::clone(&meta)));

    // The row group remains intact even when the comment has many pages.
    let unscoped = ParquetZoneSource::new(
        0,
        Arc::clone(&meta),
        schema_map.clone(),
        session.clone(),
        Arc::clone(&bloom_store),
    );
    assert_eq!(unscoped.zone_bounds().len(), 1);
    let key_pages = ParquetColumnZoneSource::new(Arc::new(unscoped), FieldOrdinal(0))
        .ok_or_else(|| vortex_err!("missing page partition"))?;
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let key_max = AggRequest::root(dtype.clone(), Max.bind(NumericalAggregateOpts::default()));
    let _questions = [MetadataRequest::Exact(key_max.clone())];
    let rank = MetadataRequest::Bound(ValueBound {
        input: bound::root(dtype.clone()),
        upper: true,
    });
    assert!(key_pages.zone_ranking_hints(&rank, &[1]).is_none());
    // `zone_bounds()` uses `OffsetIndex` only and must NOT eagerly decode `ColumnIndex` stats.
    assert_eq!(key_pages.zone_bounds().len(), 2);
    assert!(key_pages.zone_ranking_hints(&rank, &[1]).is_none());
    let scandal::compile::evidence::ProofColumn::Table { table, .. } = key_pages
        .resident_proof_column(Some(&bound::root(dtype)))?
        .ok_or_else(|| vortex_err!("missing columnar page table"))?
    else {
        vortex_bail!("expected ProofColumn::Table");
    };
    let mut exec_ctx = session.create_execution_ctx();
    let max_col = table
        .proof_column(&Max.bind(NumericalAggregateOpts::default()), &mut exec_ctx)?
        .ok_or_else(|| vortex_err!("missing columnar max proof"))?;
    assert_eq!(max_col.len(), 2);
    let ranks = key_pages
        .zone_ranking_hints(&rank, &[1, 0])
        .ok_or_else(|| vortex_err!("missing page ranking"))?;
    for (position, expected) in [199, 99].into_iter().enumerate() {
        assert_eq!(
            ranks[position]
                .as_ref()
                .and_then(|v| v.as_primitive_opt()?.pvalue()),
            Some(PValue::I32(expected))
        );
    }

    // Filter `key >= 100` prunes page 0 (`0..100`) and keeps page 1 (`100..200`).
    let pred = bound::gt_eq(
        bound::get_item("key", bound::root(schema_map.vortex_dtype().clone())),
        bound::lit(100i32),
    );
    let request = ScanRequest::project_columns(
        schema_map.vortex_dtype(),
        Some(pred),
        ColumnSelection::all(),
    )?;
    let expansion = request.for_expansion(&session);
    let relevant = ParquetZoneSource::collect_relevant_leaves(
        &schema_map,
        &meta,
        expansion.open_conjuncts(),
        &[],
    );
    assert_eq!(relevant.as_ref(), &[0]);

    let scoped = ParquetZoneSource::new(
        0,
        Arc::clone(&meta),
        schema_map.clone(),
        session.clone(),
        Arc::clone(&bloom_store),
    );
    let scoped_bounds = scoped.zone_bounds();
    assert_eq!(scoped_bounds.len(), 1);

    let upper = MetadataRequest::Bound(ValueBound::top_field(
        schema_map.vortex_dtype(),
        FieldOrdinal(0),
        true,
    )?);
    // Ranking alone must not trigger a full page-column conversion.
    assert!(scoped.zone_ranking_hints(&upper, &[1]).is_none());

    // Footer facts retain whole-group precision independently of the page cache.
    let single_zone = &scoped;
    assert_eq!(single_zone.zone_bounds().len(), 1);
    let merged_metric = single_zone
        .zone_stats(0, FieldOrdinal(1))
        .ok_or_else(|| vortex_err!("Expected merged multi-page stats for metric"))?;
    assert_eq!(
        merged_metric
            .min
            .as_ref()
            .and_then(|s| s.as_primitive_opt())
            .and_then(|p| p.pvalue()),
        Some(PValue::I32(1_000))
    );
    assert_eq!(
        merged_metric
            .max
            .as_ref()
            .and_then(|s| s.as_primitive_opt())
            .and_then(|p| p.pvalue()),
        Some(PValue::I32(1_597))
    );
    assert_eq!(merged_metric.null_count, Some(0));
    assert!(merged_metric.is_exact);

    // Independent queries reuse physical facts, never predicate masks.
    let live = scoped.prune_pages_sync(expansion.open_conjuncts())?;
    assert_eq!(live, RowSet::from_range(100..200));
    let surv_win = 100..200;
    let windowed = scoped.window(surv_win);
    let win_bounds = windowed.zone_bounds();
    assert_eq!(win_bounds.len(), 1);
    assert_eq!(
        windowed.prune_pages_sync(expansion.open_conjuncts())?,
        RowSet::from_range(0..100)
    );

    // Independent requests share physical statistics. A window with the
    // same zone count cannot borrow the parent's exact maximum.
    let key = bound::get_item("key", bound::root(schema_map.vortex_dtype().clone()));
    let max = AggRequest::top_field(
        schema_map.vortex_dtype(),
        FieldOrdinal(0),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let facts = (&scoped as &dyn ZoneSource)
        .resident_zone_facts(Some(&key))?
        .ok_or_else(|| vortex_err!("missing key facts"))?;
    let clipped = scoped.window(100..150);
    let clipped = Arc::new(clipped);
    let clipped_pages = ParquetColumnZoneSource::new(Arc::clone(&clipped), FieldOrdinal(0))
        .ok_or_else(|| vortex_err!("missing page partition"))?;
    // The shared cache has decoded both pages. A clipped window still
    // inherits the second page's upper bound, but not its exact maximum.
    assert_eq!(clipped.zone_bounds().len(), 1);
    let hints = clipped_pages
        .zone_ranking_hints(&rank, &[0, 1])
        .ok_or_else(|| vortex_err!("missing cached window hints"))?;
    assert_eq!(
        hints[0]
            .as_ref()
            .and_then(|s| s.as_primitive_opt()?.pvalue()),
        Some(PValue::I32(199))
    );
    assert!(hints[1].is_none());
    assert!(
        clipped
            .zone_ranking_hints(&MetadataRequest::Exact(max.clone()), &[0])
            .is_none()
    );
    let clipped_facts = (&clipped_pages as &dyn ZoneSource)
        .resident_zone_facts(key_max.input())?
        .ok_or_else(|| vortex_err!("missing window facts"))?;
    assert_eq!(
        clipped_facts.partials(&key_max, &ZoneSelection::all(1)),
        [None]
    );
    let scope = scheduler.scope();
    let mut session_io = scope.session();
    let mut io = IoContext::new(&scope, &mut session_io);
    let one = ZoneSelection::all(1);
    let windowed = ParquetColumnZoneSource::new(Arc::new(windowed), FieldOrdinal(0))
        .ok_or_else(|| vortex_err!("missing page partition"))?;
    let (full, _, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        (&windowed as &dyn ZoneSource).eval_aggregate(&key_max, &one, &mut io),
    )?;
    assert_eq!(
        full[0]
            .as_ref()
            .and_then(|s| s.as_primitive_opt()?.pvalue()),
        Some(PValue::I32(199))
    );
    let (partial, _, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        (clipped.as_ref() as &dyn ZoneSource).eval_aggregate(&max, &one, &mut io),
    )?;
    assert_eq!(partial, vec![None]);
    let (bound, _, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        (clipped.as_ref() as &dyn ZoneSource).bind_zone_stat(
            &key,
            max.func(),
            key.dtype(),
            &mut io,
        ),
    )?;
    assert!(bound.is_some());

    // 3. Explicit unfiltered `with_page_filters(&[], true)` avoids Cartesian cut expansion, and
    //    `with_skip_runtime_zone_index(true)` lowers directly to `Plan::Struct`.
    let unfiltered_plan = ParquetPlanBuilder::new(session.clone(), reg_id)
        .with_target_morsel_rows(None)
        .with_page_filters(&[], true)
        .build_with_schema_map(Arc::clone(&meta), schema_map.clone())?;
    let Plan::Zoned {
        data,
        zones: evidence,
    } = unfiltered_plan.without_indexes()
    else {
        vortex_bail!("Expected Plan::Zoned by default");
    };
    assert_eq!(
        evidence
            .partition(data)
            .ok_or_else(|| vortex_err!("missing executable partition"))?
            .zone_bounds()
            .len(),
        1
    );

    let unzoned_plan = ParquetPlanBuilder::new(session, reg_id)
        .with_target_morsel_rows(None)
        .with_skip_runtime_zone_index(true)
        .build_with_schema_map(Arc::clone(&meta), schema_map)?;
    let Plan::Struct { fields, row_count } = unzoned_plan.as_ref() else {
        vortex_bail!("Expected Plan::Struct");
    };

    // A cold preview must use the second page alone for this selection.
    // Compare it to actual demand after lowering and check that previewing
    // never populated the field cache or accepted a different parent window.
    let rows = RowSet::from_range(117..122);
    assert!(
        fields
            .preview_reads(FieldOrdinal(0), row_count - 1, &rows)
            .is_none()
    );
    let Some(ReadPreview::Exact(reads)) = fields.preview_reads(FieldOrdinal(0), *row_count, &rows)
    else {
        vortex_bail!("Expected exact plain page preview");
    };
    assert!(fields.resident_field_plan(FieldOrdinal(0)).is_none());
    let masks = masks_for_indices(fields.dtype(), &[0]);
    let selected = fields.field_plans(&masks)?;
    let Plan::Zoned { data, zones } = selected[0].1.as_ref() else {
        vortex_bail!("Expected key pages even without a footer wrapper");
    };
    assert_eq!(
        zones
            .partition(data)
            .ok_or_else(|| vortex_err!("detached statistics"))?
            .zone_bounds()
            .len(),
        2
    );
    let Plan::Leaf(leaf) = data.as_ref() else {
        vortex_bail!("Expected flat key leaf");
    };
    let mut demand = Vec::new();
    leaf.reads(&rows, &scandal::plan::ReadBuffers::empty(), &mut demand)?;
    assert_eq!(reads, demand);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].target.object, reg_id);
    assert!(
        reads[0].target.read.len()
            < usize::try_from(meta.row_group(0).column(0).compressed_size()).unwrap_or_default()
    );

    let scoped = Arc::new(scoped);
    let zoned = Plan::zoned(
        Arc::clone(&unzoned_plan),
        Arc::<ParquetZoneSource>::clone(&scoped),
    );
    let answer = zoned.exact_summary(&max);
    assert_eq!(
        answer.as_ref().and_then(|s| s.as_primitive_opt()?.pvalue()),
        Some(PValue::I32(199))
    );
    // Projecting metric to ordinal zero must not return key's maximum.
    let projected = DType::struct_(
        [(
            "metric",
            DType::Primitive(PType::I32, Nullability::NonNullable),
        )],
        Nullability::NonNullable,
    );
    let metric = AggRequest::top_field(
        &projected,
        FieldOrdinal(0),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let metric_max = zoned.exact_summary(&metric);
    assert_eq!(
        metric_max
            .as_ref()
            .and_then(|s| s.as_primitive_opt()?.pvalue()),
        Some(PValue::I32(1597))
    );
    assert!(
        (scoped.as_ref() as &dyn ZoneSource)
            .resident_zone_facts(Some(&bound::root(projected)))?
            .is_none()
    );
    let reused = (scoped.as_ref() as &dyn ZoneSource)
        .resident_zone_facts(max.input())?
        .ok_or_else(|| vortex_err!("lost key facts"))?;
    assert_eq!(facts.partials(&max, &one), [answer]);
    assert_eq!(reused.partials(&max, &one), facts.partials(&max, &one));

    // 4. `PageRangePlanner::plan_ranges` coalesces all contiguous `comment` pages into 1 byte range!
    let pi = meta
        .page_index()
        .ok_or_else(|| vortex_err!("Expected page_index"))?;
    let comment_oi = pi
        .offset_index(0, 2)
        .ok_or_else(|| vortex_err!("Expected comment offset_index"))?;
    assert!(comment_oi.page_locations().len() >= 6);
    let comment_chunk = meta.row_group(0).column(2);
    let coalesced = PageRangePlanner::plan_ranges(
        comment_chunk,
        Some(comment_oi.page_locations()),
        u64::try_from(file_bytes.len()).unwrap_or(u64::MAX),
        200,
        &(0..200),
        &RowSet::from_range(0..200),
        true,
    )?;
    assert_eq!(
        coalesced.len(),
        1,
        "Expected contiguous pages of comment column to coalesce into 1 ReadTarget range, got {:?}",
        coalesced
    );

    Ok(())
}

#[test]
fn parquet_cache_identity_distinct_across_row_groups_windows_and_versions() -> VortexResult<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(600))
        .set_data_page_row_count_limit(200)
        .set_write_batch_size(200)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    for base in [0_i32, 10_000] {
        let k = Int32Array::from_iter_values(base..base + 600);
        let v = Int32Array::from_iter_values((base..base + 600).map(|x| x * 2));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(k), Arc::new(v)])
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(pq_err)?;
    }
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );

    fn collect_window_plans(plan: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) -> VortexResult<()> {
        match plan.as_ref() {
            Plan::Concat(PartitionSequence::Stored(children)) => {
                for child in children {
                    collect_window_plans(child, out)?;
                }
            }
            Plan::Concat(PartitionSequence::OnDemand(seq)) => {
                for idx in 0..seq.partition_count() {
                    let child = seq.partition_plan(idx, None)?;
                    collect_window_plans(&child, out)?;
                }
            }
            _ => out.push(Arc::clone(plan)),
        }
        Ok(())
    }

    // 1. Omitted `object_identity` -> fail-closed (`None`).
    let unident_plan = ParquetPlanBuilder::with_default_session(scandal::io::ObjectId(1))
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(200))
        .build(Arc::clone(&meta))?;
    let mut unident_children = Vec::new();
    collect_window_plans(&unident_plan, &mut unident_children)?;
    assert!(
        unident_children.len() >= 4,
        "expected >= 4 unident RowGroup/window slices, got {}",
        unident_children.len()
    );
    for child in &unident_children {
        assert!(
            child.cache_identity().is_none(),
            "omitted object_identity must return None"
        );
    }

    // 2. With versioned `object_identity`: distinct fingerprints across RowGroups, intra-RG windows,
    //    and file versions; identical across two independent opens of the same versioned file.
    let id_v1 = ObjectIdentity::immutable("s3://bucket/part-0.parquet", "etag-1");
    let id_v2 = ObjectIdentity::immutable("s3://bucket/part-0.parquet", "etag-2");

    let plan_v1_a = ParquetPlanBuilder::with_default_session(scandal::io::ObjectId(1))
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(200))
        .with_object_identity(id_v1.clone())
        .build(Arc::clone(&meta))?;
    let plan_v1_b = ParquetPlanBuilder::with_default_session(scandal::io::ObjectId(2))
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(200))
        .with_object_identity(ObjectIdentity::immutable(
            "s3://bucket/part-0.parquet",
            "etag-1",
        ))
        .build(Arc::clone(&meta))?;
    let plan_v2 = ParquetPlanBuilder::with_default_session(scandal::io::ObjectId(3))
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(200))
        .with_object_identity(id_v2.clone())
        .build(Arc::clone(&meta))?;

    let (mut c_v1_a, mut c_v1_b, mut c_v2) = (Vec::new(), Vec::new(), Vec::new());
    collect_window_plans(&plan_v1_a, &mut c_v1_a)?;
    collect_window_plans(&plan_v1_b, &mut c_v1_b)?;
    collect_window_plans(&plan_v2, &mut c_v2)?;
    // 2 RowGroups, each split into multiple page-aligned windows (>= 4 children total).
    assert!(
        c_v1_a.len() >= 4,
        "expected >= 4 RowGroup/window slices across 2 RowGroups, got {}",
        c_v1_a.len()
    );

    let mut seen_fps = FxHashSet::default();
    for idx in 0..c_v1_a.len() {
        let id_a = c_v1_a[idx]
            .cache_identity()
            .ok_or_else(|| vortex_err!("missing cache_identity at child {idx}"))?;
        let id_b = c_v1_b[idx]
            .cache_identity()
            .ok_or_else(|| vortex_err!("missing cache_identity_b at child {idx}"))?;
        let id_2 = c_v2[idx]
            .cache_identity()
            .ok_or_else(|| vortex_err!("missing cache_identity_v2 at child {idx}"))?;
        assert_eq!(id_a.format_tag, "parquet");
        assert!(id_a.has_version_token());
        assert_eq!(id_a.fingerprint_bytes(), id_b.fingerprint_bytes());
        assert_ne!(id_a.fingerprint_bytes(), id_2.fingerprint_bytes());
        assert!(
            seen_fps.insert(id_a.fingerprint_bytes()),
            "distinct RowGroup/window slices must NEVER collide (duplicate at child {idx})"
        );
    }

    // 3. `ParquetFile::cache_identity()` returns `None` without a pinned revision and `Some` with one.
    let unpinned_spec = ObjectSpec::nvme("s3://bucket/part-0.parquet", Some(file_len));
    let file_unpinned = ParquetFile::from_metadata(
        unpinned_spec,
        Arc::clone(&meta),
        file_len,
        ParquetSession::new(),
    )?;
    assert!(scandal::plan::LazyNode::cache_identity(&file_unpinned).is_none());

    let file_v1 = ParquetFile::from_metadata(
        ObjectSpec::new(id_v1, 16, None, Some(file_len)),
        Arc::clone(&meta),
        file_len,
        ParquetSession::new(),
    )?;
    let file_v2 = ParquetFile::from_metadata(
        ObjectSpec::new(id_v2, 16, None, Some(file_len)),
        meta,
        file_len,
        ParquetSession::new(),
    )?;
    let lazy_fp1 = scandal::plan::LazyNode::cache_identity(&file_v1)
        .ok_or_else(|| vortex_err!("expected file_v1 cache_identity"))?
        .fingerprint_bytes();
    let lazy_fp2 = scandal::plan::LazyNode::cache_identity(&file_v2)
        .ok_or_else(|| vortex_err!("expected file_v2 cache_identity"))?
        .fingerprint_bytes();
    assert_ne!(lazy_fp1, lazy_fp2);

    Ok(())
}

#[test]
fn duckdb_style_parquet_without_encoding_stats_emits_dict_array() -> VortexResult<()> {
    let n = 512usize;
    let search_phrase_vals: Vec<String> = (0..n)
        .map(|i| format!("clickbench_search_phrase_entry_{}", i % 11))
        .collect();
    let nullable_url_vals: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 9 == 0 {
                None
            } else {
                Some(format!("https://example.org/page/{}", i % 13))
            }
        })
        .collect();
    let hinted_int_vals: Vec<i32> = (0..n).map(|i| i32::try_from(i % 7).unwrap_or(0)).collect();
    let unhinted_i64_vals: Vec<i64> = (0..n)
        .map(|i| (1_i64 << 40) + i64::try_from(i % 17).unwrap_or(0))
        .collect();
    let mixed_fallback_vals: Vec<String> = (0..n)
        .map(|i| {
            if i < 128 {
                format!("dict_prefix_{}", i % 4)
            } else {
                format!("unique_fallback_string_payload_{i:032}")
            }
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("search_phrase", DataType::Utf8, true),
        Field::new("nullable_url", DataType::Utf8, true),
        Field::new("hinted_int", DataType::Int32, true),
        Field::new("unhinted_i64", DataType::Int64, true),
        Field::new("mixed_utf8", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(
                search_phrase_vals.iter().map(|s| Some(s.as_str())),
            )),
            Arc::new(StringArray::from_iter(
                nullable_url_vals.iter().map(|o| o.as_deref()),
            )),
            Arc::new(Int32Array::from_iter(
                hinted_int_vals.iter().copied().map(Some),
            )),
            Arc::new(Int64Array::from_iter(
                unhinted_i64_vals.iter().copied().map(Some),
            )),
            Arc::new(StringArray::from_iter(
                mixed_fallback_vals.iter().map(|s| Some(s.as_str())),
            )),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(128)
        .set_write_batch_size(128)
        .set_dictionary_enabled(true)
        .set_column_dictionary_page_size_limit("mixed_utf8".into(), 128)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(raw);
    let file_len = file_bytes.len() as u64;

    let original_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .parse_and_finish(&file_bytes)
        .map_err(pq_err)?;

    // Strip `page_encoding_stats` on every column to replicate DuckDB-written Parquet metadata
    // (`enc_stats = None`, `dict_off = Some(...)`, `encodings = [PLAIN, RLE_DICTIONARY, RLE]`).
    let stripped_cols: Vec<ColumnChunkMetaData> = original_meta
        .row_group(0)
        .columns()
        .iter()
        .map(|c| {
            let mut b = ColumnChunkMetaData::builder(c.column_descr_ptr())
                .set_encodings(c.encodings().collect())
                .set_compression(c.compression())
                .set_num_values(c.num_values())
                .set_total_uncompressed_size(c.uncompressed_size())
                .set_total_compressed_size(c.compressed_size())
                .set_data_page_offset(c.data_page_offset())
                .set_dictionary_page_offset(c.dictionary_page_offset());
            if let Some(s) = c.statistics() {
                b = b.set_statistics(s.clone());
            }
            b.build().map_err(pq_err)
        })
        .collect::<VortexResult<_>>()?;
    let stripped_rg = RowGroupMetaData::builder(original_meta.file_metadata().schema_descr_ptr())
        .set_num_rows(original_meta.row_group(0).num_rows())
        .set_total_byte_size(original_meta.row_group(0).total_byte_size())
        .set_column_metadata(stripped_cols)
        .build()
        .map_err(pq_err)?;
    let stripped_meta = Arc::new(ParquetMetaData::new(
        original_meta.file_metadata().clone(),
        vec![stripped_rg],
    ));

    // Confirm DuckDB-style preconditions: `encoding_stats` absent -> `is_all_dictionary_encoded` is false!
    for col_idx in 0..5 {
        let col = stripped_meta.row_group(0).column(col_idx);
        assert!(col.page_encoding_stats().is_none());
        assert!(col.dictionary_page_offset().is_some());
        assert!(
            !is_all_dictionary_encoded(col),
            "col {col_idx} must not claim 100%-dict from footer without encoding_stats"
        );
    }

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("duckdb-no-enc-stats"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let session = ParquetSession::new();
    let schema_map =
        ParquetSchemaMap::try_new(&stripped_meta, ArrowReaderOptions::new(), &session)?;
    let all_rows = RowSet::from_range(0..n as u64);
    let mut ctx = session.create_execution_ctx();

    let decode_plan_leaf = |fields: &Arc<dyn scandal::plan::FieldSource>,
                            field_idx: usize,
                            rows: &RowSet|
     -> VortexResult<vortex_array::ArrayRef> {
        let all_fields = fields.field_plans(&[FieldMask::All])?;
        let Plan::Leaf(leaf) = all_fields[field_idx].1.as_ref() else {
            vortex_bail!("Expected Plan::Leaf for col {field_idx}");
        };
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
                    vortex_array::buffer::BufferHandle::new_host(vortex_buffer::ByteBuffer::from(
                        file_bytes.slice(s..e),
                    )),
                ))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let bufs = scandal::plan::ReadBuffers::from_entries(entries);
        let mut col_cache = scandal::ColumnCache::new();
        let mut decode_cx = scandal::plan::DecodeContext::new(&mut col_cache);
        leaf.decode(rows, &bufs, &mut decode_cx)
    };

    // 1. Default `DictionaryPolicy::Only(all)` (e.g. DuckDB retaining dictionaries):
    //    `search_phrase` (col 0), `nullable_url` (col 1), `hinted_int` (col 2), and dict-only
    //    slice of `mixed_utf8` (col 4) emit `DictArray` directly without `encoding_stats`!
    let duck_plan = ParquetPlanBuilder::new(session.clone(), obj_id)
        .with_file_len(file_len)
        .build_with_schema_map(Arc::clone(&stripped_meta), schema_map.clone())?;
    let Plan::Zoned {
        data: duck_data, ..
    } = duck_plan.without_indexes()
    else {
        vortex_bail!("Expected Plan::Zoned");
    };
    let Plan::Struct {
        fields: duck_fields,
        ..
    } = duck_data.as_ref()
    else {
        vortex_bail!("Expected Plan::Struct");
    };

    let arr0 = decode_plan_leaf(duck_fields, 0, &all_rows)?;
    assert!(
        arr0.as_opt::<Dict>().is_some(),
        "search_phrase under DictionaryPolicy::Only(all) MUST emit DictArray!"
    );
    // Re-decoding another morsel from the same RG shares the exact same `values.addr()`!
    let arr0_second = decode_plan_leaf(duck_fields, 0, &RowSet::from_range(0..64))?;
    assert_eq!(
        arr0.as_opt::<Dict>().map(|d| d.values().addr()),
        arr0_second.as_opt::<Dict>().map(|d| d.values().addr()),
        "DeferredUtf8 cached_utf8 MUST preserve stable values.addr() across intra-RG morsels!"
    );
    let flat0 = arr0.execute::<VarBinViewArray>(&mut ctx)?;
    for (i, expected) in search_phrase_vals.iter().enumerate() {
        assert_eq!(flat0.bytes_at(i).as_slice(), expected.as_bytes());
    }

    let arr1 = decode_plan_leaf(duck_fields, 1, &all_rows)?;
    assert!(
        arr1.as_opt::<Dict>().is_some(),
        "nullable_url under DictionaryPolicy::Only(all) MUST emit DictArray!"
    );
    let flat1 = arr1.execute::<VarBinViewArray>(&mut ctx)?;
    for (i, expected) in nullable_url_vals.iter().enumerate() {
        match expected {
            Some(s) => {
                assert!(flat1.is_valid(i, &mut ctx)?);
                assert_eq!(flat1.bytes_at(i).as_slice(), s.as_bytes());
            }
            None => assert!(!flat1.is_valid(i, &mut ctx)?),
        }
    }

    let arr4_full = decode_plan_leaf(duck_fields, 4, &all_rows)?;
    assert!(
        arr4_full.as_opt::<Dict>().is_none(),
        "mixed dict+PLAIN scan touching PLAIN fallback must decode flat"
    );
    let flat4 = arr4_full.execute::<VarBinViewArray>(&mut ctx)?;
    for (i, expected) in mixed_fallback_vals.iter().enumerate() {
        assert_eq!(flat4.bytes_at(i).as_slice(), expected.as_bytes());
    }
    let arr4_dict_only = decode_plan_leaf(duck_fields, 4, &RowSet::from_range(0..64))?;
    assert!(
        arr4_dict_only.as_opt::<Dict>().is_some(),
        "selection touching only RLE_DICTIONARY page of mixed column emits DictArray"
    );

    // 2. `DictionaryPolicy::Projection` (DataFusion): only hinted cols (`hinted_int`) retain
    //    `DictArray`, while unhinted `search_phrase`, `nullable_url`, and `unhinted_i64` expand
    //    directly via `decode_vortex_pages` without materializing a DictArray!
    let mut request =
        ScanRequest::project_columns(schema_map.vortex_dtype(), None, ColumnSelection::all())?;
    request.hints.dict_cols = vec![FieldOrdinal(2)];
    let df_plan = ParquetPlanBuilder::new(session.clone(), obj_id)
        .with_file_len(file_len)
        .with_dictionary_columns(&request.for_expansion(&session))
        .build_with_schema_map(Arc::clone(&stripped_meta), schema_map)?;
    let Plan::Zoned { data: df_data, .. } = df_plan.without_indexes() else {
        vortex_bail!("Expected Plan::Zoned");
    };
    let Plan::Struct {
        fields: df_fields, ..
    } = df_data.as_ref()
    else {
        vortex_bail!("Expected Plan::Struct");
    };

    let df_arr0 = decode_plan_leaf(df_fields, 0, &all_rows)?;
    assert!(
        df_arr0.as_opt::<Dict>().is_none(),
        "unhinted search_phrase under Projection policy expands directly to VarBinView"
    );
    let df_flat0 = df_arr0.execute::<VarBinViewArray>(&mut ctx)?;
    for (i, expected) in search_phrase_vals.iter().enumerate() {
        assert_eq!(df_flat0.bytes_at(i).as_slice(), expected.as_bytes());
    }

    let df_arr2 = decode_plan_leaf(df_fields, 2, &all_rows)?;
    assert!(
        df_arr2.as_opt::<Dict>().is_some(),
        "hinted_int (dict-hinted Int32 without encoding_stats) MUST emit DictArray!"
    );
    let flat2 = df_arr2.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(flat2.as_slice::<i32>(), hinted_int_vals.as_slice());

    let df_arr3 = decode_plan_leaf(df_fields, 3, &all_rows)?;
    assert!(
        df_arr3.as_opt::<Dict>().is_none(),
        "unhinted fixed-width Int64 projection should decode flat, not DictArray"
    );
    let flat3 = df_arr3.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(flat3.as_slice::<i64>(), unhinted_i64_vals.as_slice());
    Ok(())
}

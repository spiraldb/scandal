#[allow(clippy::disallowed_types)]
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BinaryArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float32Array, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    StructArray as ArrowStructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::extension::{Json, Uuid};
use arrow_schema::{DataType, Field, Fields, Schema};
use arrow_select::take::take;
use bytes::Bytes;
use parquet::DecodeResult;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::Compression;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataPushDecoder, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::variant::{VariantArrayBuilder, VariantBuilderExt};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::Struct as VortexStruct;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use scandal::morsel::{CanonicalSlots, ColumnCache};
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColumnSelection, CompareOperator, DecodeContext, Field as MaskStep, FieldMask, FieldOrdinal,
    FieldPath, FloatOrder, IoContext, LeafNode, Plan, ReadBuffers, RowSet, ScalarCompareMode,
    bound,
};
use scandal::split::WindowedPlan;

use crate::metadata::pq_err;
use crate::{
    ParquetBloomStore, ParquetIoPump, ParquetPlanBuilder, ParquetSchemaMap, ParquetSession,
    ParquetZoneSource, ShreddedPack,
};

use super::run_sans_io;
use scandal::operator::scan::ScanRequest;

#[test]
fn dremel_shell_is_local_to_one_pack_window_in_a_reused_decode_context() -> VortexResult<()> {
    let children = ArrowStructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int32, false)),
        Arc::new(Int32Array::from_iter_values(0..6)) as ArrowArrayRef,
    )]);
    let lists = ListArray::new(
        Arc::new(Field::new("item", children.data_type().clone(), false)),
        OffsetBuffer::from_lengths([1, 2, 2, 1]),
        Arc::new(children),
        None,
    );
    let batch = RecordBatch::try_from_iter([("lists", Arc::new(lists) as ArrowArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(bytes);
    let meta = ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::new()).map_err(pq_err)?;
    let session = ParquetSession::new();
    let field = Arc::clone(&meta.schema().fields()[0]);
    let dtype = session.arrow().from_arrow_field(&field)?;
    let slots = CanonicalSlots::new();
    let mut cache = ColumnCache::new();
    let mut decode = DecodeContext::new(&slots, &mut cache);
    let mut ctx = session.create_execution_ctx();
    let rows = RowSet::from_range(0..2);

    // Each window has three children but a different split between parents.
    // Reopen at the same coordinates on a different object as well.
    for (object, start) in [(ObjectId(0), 0), (ObjectId(0), 2), (ObjectId(1), 2)] {
        let pack = ShreddedPack::new(
            object,
            0,
            4,
            start..start + 2,
            FieldOrdinal(0),
            0..1,
            meta.clone(),
            Arc::clone(&field),
            dtype.clone(),
            false,
            session.clone(),
        );
        let len = u32::try_from(bytes.len()).map_err(|e| vortex_err!("{e}"))?;
        let buffers = ReadBuffers::from_entries(vec![(
            ReadTarget::new(object, ByteRead::range(0, len)),
            BufferHandle::new_host(ByteBuffer::from(bytes.clone())),
        )]);
        let actual = pack
            .decode(&rows, &buffers, &mut decode)?
            .execute_arrow(Some(field.as_ref()), &mut ctx)?;
        let expected = batch
            .column(0)
            .slice(usize::try_from(start).unwrap_or_default(), 2);
        assert_eq!(actual.as_ref(), expected.as_ref());
        assert_eq!(pack.cache_stats().misses(), 1);
        pack.subfield_leaf(0)?
            .decode(&rows, &buffers, &mut decode)?;
        assert_eq!(pack.cache_stats().hits(), 1);
    }
    Ok(())
}

#[test]
fn s4_shredded_pack_50_struct_leaves_shares_dremel_cache_and_s5_fsl_skip() -> VortexResult<()> {
    // S4: `List<Struct<f_0 .. f_49>>` (50 leaves!) + S5: `FixedSizeList<f32, 64>` across multiple pages.
    let mut sub_fields = Vec::with_capacity(50);
    for c in 0..50 {
        sub_fields.push(Field::new(format!("f_{c}"), DataType::Int32, true));
    }
    let item_struct_type = DataType::Struct(Fields::from(sub_fields));
    let item_field = Arc::new(Field::new("item", item_struct_type, true));

    let fsl_item = Arc::new(Field::new("item", DataType::Float32, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("nested_50", DataType::List(Arc::clone(&item_field)), true),
        Field::new(
            "vec_fsl",
            DataType::FixedSizeList(Arc::clone(&fsl_item), 64),
            false,
        ),
    ]));

    let num_parents = 200usize;
    // Include empty lists, a null list and a null struct inside a selected
    // list. The two disjoint runs cross page boundaries.
    let lengths = (0..num_parents).map(|i| if i == 13 { 0 } else { i % 7 });
    let total_elems = lengths.clone().sum::<usize>();
    let mut struct_cols: Vec<ArrowArrayRef> = Vec::with_capacity(50);
    let mut struct_fields_vec = Vec::with_capacity(50);
    for c in 0..50_i32 {
        struct_fields_vec.push(Field::new(format!("f_{c}"), DataType::Int32, true));
        struct_cols.push(Arc::new(Int32Array::from_iter_values(
            (0..i32::try_from(total_elems).unwrap_or(0)).map(|i| i + c * 1000),
        )));
    }
    let inner_struct = ArrowStructArray::new(
        Fields::from(struct_fields_vec),
        struct_cols,
        Some(NullBuffer::from_iter((0..total_elems).map(|i| i != 31))),
    );
    let offsets = OffsetBuffer::from_lengths(lengths);
    let list_50 = ListArray::new(
        item_field,
        offsets,
        Arc::new(inner_struct),
        Some(NullBuffer::from_iter((0..num_parents).map(|i| i != 13))),
    );

    let fsl_vals = Float32Array::from_iter_values(
        (0..u16::try_from(num_parents * 64).unwrap_or(0)).map(|i| f32::from(i) * 0.5),
    );
    let vec_fsl = FixedSizeListArray::new(fsl_item, 64, Arc::new(fsl_vals), None);

    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(20)
        .set_write_batch_size(20)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    let full_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(list_50), Arc::new(vec_fsl)],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    for start in (0..num_parents).step_by(20) {
        writer.write(&full_batch.slice(start, 20)).map_err(pq_err)?;
    }
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

    let mut meta_dec = ParquetMetaDataPushDecoder::try_new(file_len).map_err(pq_err)?;
    meta_dec
        .push_range(0..file_len, file_bytes.clone())
        .map_err(pq_err)?;
    let DecodeResult::Data(raw_meta) = meta_dec.try_decode().map_err(pq_err)? else {
        vortex_bail!("Expected metadata with page index");
    };
    let meta = Arc::new(raw_meta);

    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let arrow_meta = ArrowReaderMetadata::try_new(Arc::clone(&meta), ArrowReaderOptions::new())
        .map_err(pq_err)?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-s4-s5"),
        16,
        None,
        Some(file_len),
    ));

    // Decode 50 siblings of one pack in one context. The cache counts
    // reuse of the imported list arrays after each Dremel decode.
    let nested_dtype = session
        .arrow()
        .from_arrow_field(schema_map.arrow_schema().field(0))?;
    let pack_50 = ShreddedPack::new(
        obj_id,
        0,
        200,
        0..200,
        FieldOrdinal(0),
        0..50,
        arrow_meta.clone(),
        Arc::new(schema_map.arrow_schema().field(0).clone()),
        nested_dtype,
        true,
        session.clone(),
    );

    let canonical_slots = CanonicalSlots::new();
    let mut col_cache = ColumnCache::new();
    let mut decode_ctx = DecodeContext::new(&canonical_slots, &mut col_cache);
    let sel_rows = RowSet::from_ranges([10..25, 140..155]);

    let indices = Int32Array::from_iter_values((10..25).chain(140..155));
    let expected =
        take(full_batch.column(0).as_ref(), &indices, None).map_err(|err| vortex_err!("{err}"))?;
    let lists = expected
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| vortex_err!("expected lists"))?;
    let elements = lists
        .values()
        .as_any()
        .downcast_ref::<ArrowStructArray>()
        .ok_or_else(|| vortex_err!("expected struct elements"))?;
    let mut exec = session.create_execution_ctx();
    for sub_idx in 0..50 {
        let sub_leaf = pack_50.subfield_leaf(sub_idx)?;
        let mut reqs = Vec::new();
        sub_leaf.reads(&sel_rows, &mut reqs);
        let mut entries = Vec::with_capacity(reqs.len());
        for r in reqs {
            if let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = r.target.read
            {
                let s = usize::try_from(offset).unwrap_or(0);
                let e = s + usize::try_from(len).unwrap_or(0);
                let bb = ByteBuffer::from(file_bytes.slice(s..e));
                entries.push((r.target, BufferHandle::new_host(bb)));
            }
        }
        let bufs = ReadBuffers::from_entries(entries);
        let arr = sub_leaf.decode(&sel_rows, &bufs, &mut decode_ctx)?;
        assert_eq!(arr.len(), 30);
        let child = ArrowStructArray::new(
            Fields::from(vec![Arc::clone(&elements.fields()[sub_idx])]),
            vec![Arc::clone(elements.column(sub_idx))],
            elements.nulls().cloned(),
        );
        let expected = ListArray::new(
            Arc::new(Field::new("item", child.data_type().clone(), true)),
            lists.offsets().clone(),
            Arc::new(child),
            lists.nulls().cloned(),
        );
        let field = Field::new("nested_50", expected.data_type().clone(), true);
        let actual = arr.execute_arrow(Some(&field), &mut exec)?;
        assert_eq!(
            actual.as_ref(),
            &expected as &dyn Array,
            "sibling {sub_idx}"
        );
    }

    assert_eq!(
        pack_50.cache_stats().misses(),
        1,
        "Dremel list shell must be cached on leaf 0"
    );
    assert_eq!(
        pack_50.cache_stats().hits(),
        49,
        "All 49 remaining struct leaves must reuse cached Dremel offsets!"
    );

    // Project two list element fields through the same leaf used by the scan.
    let masks = ["f_0", "f_49"].map(|name| {
        FieldMask::Exact(
            FieldPath::root()
                .push(MaskStep::ElementType)
                .push(MaskStep::Name(name.into())),
        )
    });
    let plan = pack_50.into_projected_leaf(&masks)?;
    let Plan::Leaf(leaf) = plan.as_ref() else {
        vortex_bail!("expected a projected Parquet leaf")
    };
    let mut reads = Vec::new();
    leaf.reads(&sel_rows, &mut reads);
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let mut node_io = IoContext::new(&scope, &mut io_sess);
    let (buffers, gets, bytes_2_of_50) = run_sans_io(
        &scheduler,
        &file_bytes,
        node_io.fetch(reads.into_iter().map(|request| request.target)),
    )?;
    assert!(gets > 0);
    let proj_arr = leaf.decode(&sel_rows, &buffers, &mut decode_ctx)?;
    let DType::List(element, _) = proj_arr.dtype() else {
        vortex_bail!("expected a projected list")
    };
    let DType::Struct(fields, _) = element.as_ref() else {
        vortex_bail!("expected projected struct elements")
    };
    assert_eq!(fields.names(), &FieldNames::from(["f_0", "f_49"]));
    assert_eq!(proj_arr.len(), 30);
    assert!(
        bytes_2_of_50 * 5 < file_len,
        "Projecting 2 of 50 sub-fields must read a tiny fraction of file bytes ({bytes_2_of_50} vs {file_len})"
    );

    // 2. Verify `S5`: `FixedSizeList<f32, 64>` with sparse `RowSet` (Indices) skips unselected vector pages!
    let fsl_dtype = session
        .arrow()
        .from_arrow_field(schema_map.arrow_schema().field(1))?;
    let pack_fsl = ShreddedPack::new(
        obj_id,
        0,
        200,
        0..200,
        FieldOrdinal(1),
        50..51,
        arrow_meta,
        Arc::new(schema_map.arrow_schema().field(1).clone()),
        fsl_dtype,
        true,
        session,
    );
    let sparse_rows = RowSet::from_indices(vec![5, 185])?; // Only 2 of 10 pages!
    let full_fsl_bytes = u64::try_from(meta.row_group(0).column(50).compressed_size()).unwrap_or(1);
    let planned = pack_fsl.planned_ranges(&sparse_rows, &[50])?;
    let fetched_fsl_bytes: u64 = planned.iter().map(|r| r.end - r.start).sum();
    assert!(
        fetched_fsl_bytes * 2 <= full_fsl_bytes,
        "S5: FixedSizeList OffsetIndex skip must read <= 50% of column bytes ({fetched_fsl_bytes} vs {full_fsl_bytes})"
    );
    Ok(())
}

#[test]
fn s1_variant_and_canonical_extension_types_uuid_json() -> VortexResult<()> {
    // Build a 2-RowGroup Parquet file containing:
    // - `v` (`arrow.parquet.variant` via `VariantArrayBuilder`),
    // - `id` (`arrow.uuid` FixedSizeBinary(16)),
    // - `doc` (`arrow.json` Utf8).
    let mut vb0 = VariantArrayBuilder::new(2);
    vb0.new_object().with_field("k", 42_i32).finish();
    vb0.append_value("hello");
    let var0 = vb0.build();
    let var_field = var0.field("v").with_nullable(true);

    let mut uuid_field = Field::new("id", DataType::FixedSizeBinary(16), false);
    uuid_field
        .try_with_extension_type(Uuid)
        .map_err(|e| vortex_err!("{e}"))?;

    let mut json_field = Field::new("doc", DataType::Utf8, false);
    json_field
        .try_with_extension_type(Json::default())
        .map_err(|e| vortex_err!("{e}"))?;

    let schema = Arc::new(Schema::new(vec![var_field, uuid_field, json_field]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;

    let uuids0 = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2_u8; 16]].into_iter())
        .map_err(|e| vortex_err!("{e}"))?;
    let jsons0 = StringArray::from(vec![r#"{"a":1}"#, r#"{"a":2}"#]);
    let batch0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ArrowArrayRef::from(var0),
            Arc::new(uuids0),
            Arc::new(jsons0),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch0).map_err(pq_err)?;

    let mut vb1 = VariantArrayBuilder::new(2);
    vb1.new_object().with_field("k", 99_i32).finish();
    vb1.append_null();
    let var1 = vb1.build();
    let uuids1 = FixedSizeBinaryArray::try_from_iter([[3_u8; 16], [4_u8; 16]].into_iter())
        .map_err(|e| vortex_err!("{e}"))?;
    let jsons1 = StringArray::from(vec![r#"{"b":true}"#, r#"null"#]);
    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ArrowArrayRef::from(var1),
            Arc::new(uuids1),
            Arc::new(jsons1),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch1).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);

    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .parse_and_finish(&file_bytes)
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-variant-ext"),
        16,
        Some(CoalesceConfig::object_storage()),
        Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
    ));
    let plan = ParquetPlanBuilder::new(session.clone(), obj_id).build(meta)?;

    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
            }
        }
    }
    let total_rows: usize = batches.iter().map(|b| b.len()).sum();
    assert_eq!(
        total_rows, 4,
        "Both Variant+UUID+JSON row groups must decode independently"
    );

    // Verify extension DTypes survived: field 0 is `DType::Variant`, fields 1 & 2 are `DType::Extension`!
    let first_st = batches[0]
        .as_opt::<VortexStruct>()
        .ok_or_else(|| vortex_err!("Expected StructArray"))?;
    assert!(matches!(
        first_st.unmasked_field(0).dtype(),
        DType::Variant(_)
    ));
    assert!(matches!(
        first_st.unmasked_field(1).dtype(),
        DType::Extension(_)
    ));
    assert!(matches!(
        first_st.unmasked_field(2).dtype(),
        DType::Extension(_)
    ));

    let mut exec_ctx = session.create_execution_ctx();
    let json_val = first_st
        .unmasked_field(2)
        .execute_scalar(0, &mut exec_ctx)?;
    assert!(!json_val.is_null());
    Ok(())
}

#[test]
fn selective_dict_multi_conjunct_float_and_int_filter_scan() -> VortexResult<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("l_shipdate", DataType::Int32, false),
        Field::new("l_discount", DataType::Float64, false),
        Field::new("l_quantity", DataType::Float64, false),
    ]));
    let rows = 5_000_i32;
    let shipdate =
        Int32Array::from_iter_values((0..rows).map(|i| 8000 + ((i * 2500) / rows) + (i % 7)));
    let discount = Float64Array::from_iter_values(
        (0..rows).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
    );
    let quantity = Float64Array::from_iter_values(
        (0..rows).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))),
    );
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(shipdate.clone()),
            Arc::new(discount.clone()),
            Arc::new(quantity),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let mut expected = 0usize;
    for i in 0..usize::try_from(rows).unwrap_or(0) {
        if shipdate.value(i) >= 10_400 && discount.value(i) < 0.03 {
            expected += 1;
        }
    }

    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(500)
        .set_dictionary_page_size_limit(64 * 1024)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-flt-dict"),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let session = ParquetSession::new();

    let root_dt = DType::struct_(
        [
            (
                "l_shipdate",
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ),
            (
                "l_discount",
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ),
            (
                "l_quantity",
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ),
        ],
        Nullability::NonNullable,
    );
    let filter = bound::and(
        bound::gt_eq(
            bound::col("l_shipdate", root_dt.clone()),
            bound::lit(10_400_i32),
        ),
        bound::compare_with_mode(
            CompareOperator::Lt,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            bound::col("l_discount", root_dt.clone()),
            bound::lit(0.03_f64),
        ),
    );
    let request = ScanRequest::project_columns(
        &root_dt,
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(2)]),
    )?;
    let expansion = request.for_expansion(&session);
    let mut node_io = IoContext::new(&scope, &mut io_sess);
    let (plan, _, _) = run_sans_io(
        &scheduler,
        &file_bytes,
        ParquetPlanBuilder::new(session, obj_id)
            .with_target_morsel_rows(Some(1_000))
            .open_pruned(
                file_len,
                &request.input_masks().total_cols,
                expansion.open_conjuncts(),
                &mut node_io,
            ),
    )?;

    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut total = 0usize;
    for _ in 0..256 {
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
    assert_eq!(total, expected);
    Ok(())
}

/// Deep nested Parquet `Struct` + shredded `Variant` leaf pruning via `&[FieldMask]`
/// and nested `FieldPath` 0-I/O `ZoneSource::bind_zone_stat` lookup.
#[test]
fn nested_field_mask_prunes_parquet_struct_and_shredded_variant_leaves_with_zero_io()
-> VortexResult<()> {
    let n = 256_usize;

    // Build `Struct { user: Struct { address: Struct { zip: Int32, street: Utf8, city: Utf8 }, bio: Utf8 }, payload: Int64 }`:
    let zip_arr =
        Int32Array::from_iter_values((0..n).map(|i| 10_000 + i32::try_from(i).unwrap_or(0) * 3));
    let street_arr =
        StringArray::from_iter_values((0..n).map(|i| format!("street_heavy_leaf_{i:064}")));
    let city_arr =
        StringArray::from_iter_values((0..n).map(|i| format!("city_heavy_leaf_{i:064}")));
    let addr_fields: Fields = vec![
        Field::new("zip", DataType::Int32, false),
        Field::new("street", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
    ]
    .into();
    let addr_struct = ArrowStructArray::try_new(
        addr_fields.clone(),
        vec![Arc::new(zip_arr), Arc::new(street_arr), Arc::new(city_arr)],
        None,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let bio_arr = StringArray::from_iter_values((0..n).map(|i| format!("bio_heavy_leaf_{i:064}")));
    let user_fields: Fields = vec![
        Field::new("address", DataType::Struct(addr_fields), false),
        Field::new("bio", DataType::Utf8, false),
    ]
    .into();
    let user_struct = ArrowStructArray::try_new(
        user_fields.clone(),
        vec![Arc::new(addr_struct), Arc::new(bio_arr)],
        None,
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let payload_arr = Int64Array::from_iter_values((0..n).map(|i| (i as i64) * 99));

    // Also include a shredded `Variant` column (`metadata`, `value`, `typed_value: Struct { kept: Int64, dropped: Utf8 }`)!
    let var_meta_arr = BinaryArray::from_iter_values((0..n).map(|_| [1_u8, 0_u8]));
    let var_val_arr = BinaryArray::from_iter((0..n).map(|i| (i % 4 == 0).then_some([0_u8, 0_u8])));
    let tv_kept = Int64Array::from_iter_values((0..n).map(|i| (i as i64) + 500));
    let tv_dropped = StringArray::from_iter_values(
        (0..n).map(|i| format!("shredded_variant_dropped_leaf_{i:064}")),
    );
    let tv_fields: Fields = vec![
        Field::new("kept", DataType::Int64, true),
        Field::new("dropped", DataType::Utf8, true),
    ]
    .into();
    let tv_struct = ArrowStructArray::try_new(
        tv_fields.clone(),
        vec![Arc::new(tv_kept), Arc::new(tv_dropped)],
        None,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let var_fields: Fields = vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Struct(tv_fields), true),
    ]
    .into();
    let var_struct = ArrowStructArray::try_new(
        var_fields.clone(),
        vec![
            Arc::new(var_meta_arr),
            Arc::new(var_val_arr),
            Arc::new(tv_struct),
        ],
        None,
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut var_field = Field::new("ev", DataType::Struct(var_fields), false);
    #[allow(clippy::disallowed_types)]
    let ext_meta: HashMap<_, _> = [(
        "ARROW:extension:name".to_string(),
        "arrow.parquet.variant".to_string(),
    )]
    .into_iter()
    .collect();
    var_field.set_metadata(ext_meta);

    let schema = Arc::new(Schema::new(vec![
        Field::new("user", DataType::Struct(user_fields), false),
        Field::new("payload", DataType::Int64, false),
        var_field,
    ]));

    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(user_struct),
            Arc::new(payload_arr),
            Arc::new(var_struct),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(out);
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

    let mut dec = ParquetMetaDataPushDecoder::try_new(file_len)
        .map_err(pq_err)?
        .with_page_index_policy(PageIndexPolicy::Optional);
    dec.push_range(0..file_len, file_bytes.clone())
        .map_err(pq_err)?;
    let DecodeResult::Data(raw_meta) = dec.try_decode().map_err(pq_err)? else {
        vortex_bail!("expected decoded ParquetMetaData");
    };
    let meta = Arc::new(raw_meta);

    // Physical leaf layout in RowGroup 0:
    // 0: user.address.zip (ALLOWED)
    // 1: user.address.street (FORBIDDEN)
    // 2: user.address.city (FORBIDDEN)
    // 3: user.bio (FORBIDDEN)
    // 4: payload (FORBIDDEN)
    // 5: ev.metadata (ALLOWED when projecting ev.kept)
    // 6: ev.value (ALLOWED when projecting ev.kept)
    // 7: ev.typed_value.kept (ALLOWED when projecting ev.kept)
    // 8: ev.typed_value.dropped (FORBIDDEN!)
    let chunk_bounds = |leaf_idx: usize| -> VortexResult<Range<u64>> {
        let cm = meta.row_group(0).column(leaf_idx);
        let (start, len) = cm.byte_range();
        Ok(start..(start + len))
    };
    let forbidden_leaves = [1_usize, 2, 3, 4, 8];
    let mut forbidden_ranges = Vec::new();
    for &leaf_idx in &forbidden_leaves {
        forbidden_ranges.push((leaf_idx, chunk_bounds(leaf_idx)?));
    }

    let session = ParquetSession::new();

    // 1. Verify `ParquetZoneSource::zone_stats_for_path` resolves `user.address.zip` in 0 I/O!
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let dummy_sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let dummy_obj = dummy_sched.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-nested-zones"),
        16,
        None,
        Some(file_len),
    ));
    let bloom_store = Arc::new(ParquetBloomStore::new(dummy_obj, Arc::clone(&meta)));
    let zone_src = ParquetZoneSource::new(
        0,
        Arc::clone(&meta),
        schema_map,
        session.clone(),
        bloom_store,
    );
    let zip_path = FieldPath::from_name("user").push("address").push("zip");
    let z0_stats = zone_src
        .zone_stats_for_path(0, &zip_path, None)
        .ok_or_else(|| vortex_err!("expected zone_stats_for_path on user.address.zip"))?;
    assert_eq!(z0_stats.min, Some(Scalar::from(10_000_i32)));
    assert_eq!(z0_stats.null_count, Some(0));

    // 2. Scan projecting `[user.address.zip, ev.kept]` with `coalesce: None` and assert 0 I/O on leaves 1, 2, 3, 4, 8!
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-nested-mask-scan"),
        16,
        None,
        Some(file_len),
    ));
    let plan = ParquetPlanBuilder::new(session.clone(), obj_id)
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(64))
        .build(Arc::clone(&meta))?;

    // The nested pack is a single leaf in the plan. Its non-repeated
    // ZIP pages still refer to physical parent rows.
    let zip = bound::get_item(
        "zip",
        bound::get_item("address", bound::col("user", plan.dtype().clone())),
    );
    let request = ScanRequest::project_columns(
        plan.dtype(),
        Some(bound::gt_eq(zip, bound::lit(10_384_i32))),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    assert_eq!(
        zone_src.prune_pages_sync(request.for_expansion(&session).open_conjuncts())?,
        RowSet::from_range(128..256)
    );
    let filtered = ParquetPlanBuilder::new(session.clone(), obj_id)
        .with_file_len(file_len)
        .with_target_morsel_rows(None)
        .build(Arc::clone(&meta))?;
    for (input, expected, pruned) in [
        (WindowedPlan::slice(&filtered, 79..224)?, 96, 1),
        (filtered, 128, 2),
    ] {
        let scan = Scan::open_with_scheduler(
            input,
            request.clone(),
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        let mut rows = 0;
        for _ in 0..256 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(batch) => rows += batch.len(),
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                    ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            }
        }
        assert_eq!(rows, expected);
        assert_eq!(scan.telemetry().static_zones_pruned, pruned);
    }
    let ev_kept_path = FieldPath::from_name("ev").push("kept");
    let masks = vec![FieldMask::Exact(zip_path), FieldMask::Exact(ev_kept_path)];
    let request = ScanRequest::project_masks(plan.dtype(), None, &masks)?;
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut read_ranges = Vec::new();
    let mut batches = Vec::new();

    for _ in 0..1024_u64 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut reads = Vec::new();
                scheduler.take_reads(64, &mut reads);
                for rd in reads {
                    if let ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } = rd.read
                    {
                        read_ranges.push(offset..offset + u64::from(len));
                        let s = usize::try_from(offset).unwrap_or(0);
                        let e = s + usize::try_from(len).unwrap_or(0);
                        let sliced =
                            ByteBuffer::copy_from(&file_bytes[s..e]).aligned(rd.read.alignment());
                        scheduler.complete(
                            rd.id,
                            Ok(PhysicalReadResult::new(
                                BufferHandle::new_host(sliced),
                                Some(file_len),
                            )),
                        );
                    }
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }

    assert!(!read_ranges.is_empty());
    for rd in &read_ranges {
        for (leaf_idx, forb) in &forbidden_ranges {
            let overlaps = rd.start < forb.end && forb.start < rd.end;
            assert!(
                !overlaps,
                "Projected [user.address.zip, ev.kept] MUST issue 0 I/O on unreferenced Parquet leaf {leaf_idx}! read={rd:?} overlapped forbidden={forb:?}"
            );
        }
    }

    // Verify pruned nested Struct & Variant output values across all 256 rows:
    let total_rows: usize = batches.iter().map(|b| b.len()).sum();
    assert_eq!(total_rows, n);

    let mut actual_zips = Vec::with_capacity(n);
    let mut exec_ctx = session.create_execution_ctx();
    for b in &batches {
        let root_st = b
            .as_opt::<VortexStruct>()
            .ok_or_else(|| vortex_err!("expected root StructArray"))?;
        assert_eq!(root_st.struct_fields().nfields(), 2);
        assert_eq!(
            root_st.struct_fields().field_name(0).map(AsRef::as_ref),
            Some("user")
        );
        assert_eq!(
            root_st.struct_fields().field_name(1).map(AsRef::as_ref),
            Some("ev")
        );

        let user_st = root_st
            .unmasked_field(0)
            .as_opt::<VortexStruct>()
            .ok_or_else(|| vortex_err!("expected user StructArray"))?;
        assert_eq!(user_st.struct_fields().nfields(), 1);
        let addr_st = user_st
            .unmasked_field(0)
            .as_opt::<VortexStruct>()
            .ok_or_else(|| vortex_err!("expected address StructArray"))?;
        assert_eq!(addr_st.struct_fields().nfields(), 1);
        assert_eq!(
            addr_st.struct_fields().field_name(0).map(AsRef::as_ref),
            Some("zip")
        );
        let zip_col = addr_st.unmasked_field(0);
        for r in 0..zip_col.len() {
            let s = zip_col.execute_scalar(r, &mut exec_ctx)?;
            actual_zips.push(i32::try_from(&s)?);
        }

        let ev_col = root_st.unmasked_field(1);
        assert!(matches!(ev_col.dtype(), DType::Variant(_)));
        assert_eq!(ev_col.len(), b.len());
    }
    let expected_zips: Vec<i32> = (0..n)
        .map(|i| 10_000 + i32::try_from(i).unwrap_or(0) * 3)
        .collect();
    assert_eq!(actual_zips, expected_zips);
    Ok(())
}

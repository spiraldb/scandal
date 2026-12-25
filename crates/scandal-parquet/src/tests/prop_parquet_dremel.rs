//! Seeded deterministic differential oracle suite comparing `scandal`'s Zero-Arrow
//! `formats/parquet` reader + `ShreddedPack` Dremel directly against `parquet-rs`
//! (`ParquetRecordBatchReaderBuilder`) across encodings, compressions, DataPage V1/V2,
//! nested types, and skewed `RowSet` selectivities (`0%`, `0.1%`, `1%`, `50%`, `99.9%`, `100%`).

use std::sync::Arc;

use crate::ParquetPlanBuilder;
use arrow_array::{
    Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Float32Array,
    Float64Array, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray,
    StructArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, Expression, IoContext, col, eq, gt_eq, lit};
use vortex_array::buffer::BufferHandle;
use vortex_arrow::ExecuteArrowExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn gen_bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

fn drive_scheduler(scheduler: &IoScheduler, obj_id: scandal::io::ObjectId, data: &Bytes) {
    let mut reads = Vec::new();
    scheduler.take_reads(64, &mut reads);
    let total = u64::try_from(data.len()).unwrap_or(0);
    for pr in reads {
        if pr.object != obj_id {
            continue;
        }
        let slice = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => {
                let s = usize::try_from(offset).unwrap_or(0);
                let e = s
                    .saturating_add(usize::try_from(len).unwrap_or(0))
                    .min(data.len());
                data.slice(s..e)
            }
            ByteRead::Suffix { len_bytes: len } => {
                let l = usize::try_from(len).unwrap_or(0).min(data.len());
                data.slice(data.len() - l..)
            }
        };
        scheduler.complete(
            pr.id,
            Ok(PhysicalReadResult {
                bytes: BufferHandle::new_host(ByteBuffer::from(slice)),
                object_len_bytes: Some(total),
            }),
        );
    }
}

pub(super) fn read_with_scandal(
    bytes: &Bytes,
    filter: Option<&Expression>,
) -> VortexResult<Option<RecordBatch>> {
    let session = VortexSession::empty();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let len = u64::try_from(bytes.len()).unwrap_or(0);
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("prop-pq"),
        4,
        Some(CoalesceConfig::in_memory()),
        Some(len),
    ));
    let io_scope = scheduler.scope();
    let mut io_session = io_scope.session();
    let plan = {
        let mut node_io = IoContext::new(&io_scope, &mut io_session);
        let builder = ParquetPlanBuilder::new(session, obj_id);
        let all = ColumnSelection::all();
        let mut fut = Box::pin(builder.open_pruned(len, &all, &[], &mut node_io));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => break res?,
                std::task::Poll::Pending => drive_scheduler(&scheduler, obj_id, bytes),
            }
        }
    };
    let bound_filter = filter.map(|f| f.clone().bind(plan.dtype())).transpose()?;
    let request = ScanRequest::new(bound_filter, scandal::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let mut w = scan.worker();
    let mut batches = Vec::new();
    let mut done = false;
    for _ in 0..10_000 {
        match w.step()? {
            ScanWorkerProgress::Compute(work) => {
                w.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let mut ctx = vortex_array::ExecutionCtx::new(VortexSession::empty());
                let arrow = arr.execute_arrow(None, &mut ctx)?;
                let st = arrow
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| vortex_err!("expected StructArray"))?;
                batches.push(RecordBatch::from(st));
            }
            ScanWorkerProgress::Done => {
                done = true;
                break;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        drive_scheduler(&scheduler, obj_id, bytes);
    }
    assert!(
        done,
        "Scan did not reach ScanWorkerProgress::Done within 10_000 steps"
    );
    if batches.is_empty() {
        Ok(None)
    } else {
        let schema = batches[0].schema();
        Ok(Some(
            concat_batches(&schema, &batches).map_err(|e| vortex_err!("{e}"))?,
        ))
    }
}

fn read_with_oracle(
    bytes: &Bytes,
    keep_mask: Option<&BooleanArray>,
) -> VortexResult<Option<RecordBatch>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
        .map_err(|e| vortex_err!("{e}"))?
        .build()
        .map_err(|e| vortex_err!("{e}"))?;
    let batches: Vec<RecordBatch> = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| vortex_err!("{e}"))?;
    if batches.is_empty() {
        return Ok(None);
    }
    let schema = batches[0].schema();
    let full = concat_batches(&schema, &batches).map_err(|e| vortex_err!("{e}"))?;
    match keep_mask {
        Some(m) => {
            let filtered = filter_record_batch(&full, m).map_err(|e| vortex_err!("{e}"))?;
            if filtered.num_rows() == 0 {
                Ok(None)
            } else {
                Ok(Some(filtered))
            }
        }
        None => Ok(Some(full)),
    }
}

fn assert_batches_equal(
    actual: Option<RecordBatch>,
    expected: Option<RecordBatch>,
    ctx: &str,
) -> VortexResult<()> {
    assert_eq!(
        actual.as_ref().map(RecordBatch::num_rows),
        expected.as_ref().map(RecordBatch::num_rows),
        "row count mismatch for {ctx}"
    );
    if let (Some(a), Some(e)) = (actual, expected) {
        for c in 0..a.num_columns() {
            let ac = arrow_cast::cast(a.column(c), e.column(c).data_type())
                .map_err(|err| vortex_err!("{err}"))?;
            assert_eq!(
                ac.as_ref(),
                e.column(c).as_ref(),
                "col {c} mismatch for {ctx}"
            );
        }
    }
    Ok(())
}

fn build_flat_batch(rng: &mut Rng, n: usize) -> VortexResult<RecordBatch> {
    let i32_vals: Vec<i32> = (0..n).map(|i| i32::try_from(i).unwrap_or(0)).collect();
    let stripe_vals: Vec<i32> = (0..n).map(|i| i32::try_from(i % 2).unwrap_or(0)).collect();
    let i64_vals: Vec<Option<i64>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.gen_bool(1, 10) {
                None
            } else {
                Some(rng.next_u64() as i64)
            }
        })
        .collect();
    let f32_vals: Vec<Option<f32>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.gen_bool(1, 12) {
                None
            } else if i % 17 == 0 {
                Some(-0.0)
            } else {
                Some((i as f32) * 0.25)
            }
        })
        .collect();
    let f64_vals: Vec<f64> = (0..n).map(|i| (i as f64) * 1.5).collect();
    let bool_vals: Vec<Option<bool>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.gen_bool(1, 8) {
                None
            } else {
                Some(rng.gen_bool(1, 2))
            }
        })
        .collect();
    let utf8_vals: Vec<Option<String>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.gen_bool(1, 10) {
                None
            } else if i % 3 == 0 {
                Some(format!("s{i}"))
            } else {
                Some(format!("outline_utf8_🦀_{i}_payload_string"))
            }
        })
        .collect();
    let bin_vals: Vec<&[u8]> = (0..n)
        .map(|i| {
            if i % 2 == 0 {
                b"ab".as_slice()
            } else {
                b"0123456789abcdef".as_slice()
            }
        })
        .collect();
    let fsb_vals: Vec<[u8; 16]> = (0..n)
        .map(|i| {
            let mut b = [0u8; 16];
            b[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            b
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("stripe", DataType::Int32, false),
        Field::new("i64_col", DataType::Int64, true),
        Field::new("f32_col", DataType::Float32, true),
        Field::new("f64_col", DataType::Float64, false),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("utf8_col", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, false),
        Field::new("fsb_col", DataType::FixedSizeBinary(16), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(i32_vals)),
            Arc::new(Int32Array::from(stripe_vals)),
            Arc::new(Int64Array::from(i64_vals)),
            Arc::new(Float32Array::from(f32_vals)),
            Arc::new(Float64Array::from(f64_vals)),
            Arc::new(BooleanArray::from(bool_vals)),
            Arc::new(StringArray::from(utf8_vals)),
            Arc::new(BinaryArray::from(bin_vals)),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(fsb_vals.iter().map(|b| b.as_slice()))
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn differential_flat_encodings_compressions_v1_v2_and_selectivities() -> VortexResult<()> {
        let mut rng = Rng(0x5EED_C0DE_0001);
        let n = 1_000;
        let batch = build_flat_batch(&mut rng, n)?;

        let configs = [
            (
                WriterVersion::PARQUET_1_0,
                Compression::UNCOMPRESSED,
                Encoding::PLAIN,
            ),
            (
                WriterVersion::PARQUET_2_0,
                Compression::SNAPPY,
                Encoding::PLAIN,
            ),
            (
                WriterVersion::PARQUET_2_0,
                Compression::ZSTD(Default::default()),
                Encoding::RLE_DICTIONARY,
            ),
            (
                WriterVersion::PARQUET_2_0,
                Compression::LZ4_RAW,
                Encoding::BYTE_STREAM_SPLIT,
            ),
            (
                WriterVersion::PARQUET_2_0,
                Compression::ZSTD(Default::default()),
                Encoding::DELTA_BINARY_PACKED,
            ),
        ];

        let thresholds = [
            ("0%", i32::MAX),
            ("0.1%", 999),
            ("1%", 990),
            ("50%", 500),
            ("99.9%", 1),
            ("100%", 0),
        ];

        for (ver, comp, enc) in configs {
            let mut props = WriterProperties::builder()
                .set_writer_version(ver)
                .set_compression(comp)
                .set_data_page_size_limit(512)
                .set_statistics_enabled(EnabledStatistics::Page);
            if enc == Encoding::RLE_DICTIONARY {
                props = props.set_dictionary_enabled(true);
            } else if enc == Encoding::BYTE_STREAM_SPLIT {
                props = props
                    .set_dictionary_enabled(false)
                    .set_column_encoding("f32_col".into(), Encoding::BYTE_STREAM_SPLIT)
                    .set_column_encoding("f64_col".into(), Encoding::BYTE_STREAM_SPLIT);
            } else if enc == Encoding::DELTA_BINARY_PACKED {
                props = props
                    .set_dictionary_enabled(false)
                    .set_column_encoding("id".into(), Encoding::DELTA_BINARY_PACKED)
                    .set_column_encoding("i64_col".into(), Encoding::DELTA_BINARY_PACKED)
                    .set_column_encoding("utf8_col".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY)
                    .set_column_encoding("bin_col".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY);
            } else {
                props = props.set_dictionary_enabled(false).set_encoding(enc);
            }
            let mut out = Vec::new();
            {
                let mut writer =
                    ArrowWriter::try_new(&mut out, batch.schema(), Some(props.build()))
                        .map_err(|e| vortex_err!("{e}"))?;
                writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
                writer.close().map_err(|e| vortex_err!("{e}"))?;
            }
            let bytes = Bytes::from(out);

            for (label, thresh) in thresholds {
                let filter = gt_eq(col("id"), lit(thresh));
                let mask_bools: Vec<bool> = (0..n)
                    .map(|i| i32::try_from(i).unwrap_or(0) >= thresh)
                    .collect();
                assert_batches_equal(
                    read_with_scandal(&bytes, Some(&filter))?,
                    read_with_oracle(&bytes, Some(&BooleanArray::from(mask_bools)))?,
                    &format!("{ver:?} {comp:?} {enc:?} {label}"),
                )?;
            }

            let extra_filters: Vec<(&str, Expression, Vec<bool>)> = vec![
                (
                    "single_0",
                    eq(col("id"), lit(0_i32)),
                    (0..n).map(|i| i == 0).collect(),
                ),
                (
                    "single_last",
                    eq(col("id"), lit(i32::try_from(n - 1).unwrap_or(0))),
                    (0..n).map(|i| i == n - 1).collect(),
                ),
                (
                    "alternating_stripe",
                    eq(col("stripe"), lit(1_i32)),
                    (0..n).map(|i| i % 2 == 1).collect(),
                ),
            ];
            for (label, filter, mask_bools) in extra_filters {
                assert_batches_equal(
                    read_with_scandal(&bytes, Some(&filter))?,
                    read_with_oracle(&bytes, Some(&BooleanArray::from(mask_bools)))?,
                    &format!("{ver:?} {comp:?} {enc:?} {label}"),
                )?;
            }
        }
        Ok(())
    }

    #[test]
    fn differential_nested_dremel_lists_structs_maps_and_fsl() -> VortexResult<()> {
        let n = 256;
        let id_arr = Int32Array::from_iter_values(0..i32::try_from(n).unwrap_or(0));
        let stripe_arr =
            Int32Array::from_iter_values((0..n).map(|i| i32::try_from(i % 2).unwrap_or(0)));

        // 1. List<Int64?> with empty lists, nulls, and contiguous all-null run (80..120)
        let mut l_i64_off = vec![0i32];
        let mut l_i64_vals = Vec::new();
        let mut l_i64_nulls = Vec::new();
        for i in 0..n {
            if (80..120).contains(&i) || i % 7 == 0 {
                l_i64_nulls.push(false);
                l_i64_off.push(*l_i64_off.last().unwrap_or(&0));
            } else if i % 5 == 0 {
                l_i64_nulls.push(true);
                l_i64_off.push(*l_i64_off.last().unwrap_or(&0));
            } else {
                l_i64_nulls.push(true);
                l_i64_vals.push(Some(i64::from(i32::try_from(i).unwrap_or(0)) * 10));
                l_i64_vals.push(None);
                l_i64_off.push(l_i64_off.last().unwrap_or(&0) + 2);
            }
        }
        let l_i64_field = Arc::new(Field::new("item", DataType::Int64, true));
        let l_i64_arr = ListArray::new(
            Arc::clone(&l_i64_field),
            OffsetBuffer::new(ScalarBuffer::from(l_i64_off)),
            Arc::new(Int64Array::from(l_i64_vals)),
            Some(NullBuffer::new(BooleanBuffer::from(l_i64_nulls))),
        );

        // 2. List<Utf8?>
        let mut l_str_off = vec![0i32];
        let mut l_str_vals = Vec::new();
        for i in 0..n {
            if i % 4 == 0 {
                l_str_off.push(*l_str_off.last().unwrap_or(&0));
            } else {
                l_str_vals.push(Some(format!("item_{i}")));
                l_str_off.push(l_str_off.last().unwrap_or(&0) + 1);
            }
        }
        let l_str_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let l_str_arr = ListArray::new(
            Arc::clone(&l_str_field),
            OffsetBuffer::new(ScalarBuffer::from(l_str_off)),
            Arc::new(StringArray::from(l_str_vals)),
            None,
        );

        // 3. List<List<Int32>>
        let mut outer_off = vec![0i32];
        let mut inner_off = vec![0i32];
        let mut inner_vals = Vec::new();
        for i in 0..n {
            if i % 3 == 0 {
                outer_off.push(*outer_off.last().unwrap_or(&0));
            } else {
                inner_vals.push(i32::try_from(i).unwrap_or(0));
                inner_off.push(inner_off.last().unwrap_or(&0) + 1);
                outer_off.push(outer_off.last().unwrap_or(&0) + 1);
            }
        }
        let inner_item = Arc::new(Field::new("item", DataType::Int32, false));
        let inner_list = Arc::new(ListArray::new(
            Arc::clone(&inner_item),
            OffsetBuffer::new(ScalarBuffer::from(inner_off)),
            Arc::new(Int32Array::from(inner_vals)),
            None,
        ));
        let outer_item = Arc::new(Field::new("item", DataType::List(inner_item), false));
        let l_l_i32_arr = ListArray::new(
            Arc::clone(&outer_item),
            OffsetBuffer::new(ScalarBuffer::from(outer_off)),
            inner_list,
            None,
        );

        // 4. FixedSizeList<Float32, 8>
        let fsl_vals = Float32Array::from_iter_values((0..(n * 8)).map(|i| i as f32 * 0.5));
        let fsl_field = Arc::new(Field::new("item", DataType::Float32, false));
        let fsl_arr = FixedSizeListArray::new(Arc::clone(&fsl_field), 8, Arc::new(fsl_vals), None);

        // 5. Struct<a: Int32, b: List<Utf8?>>
        let mut sb_off = vec![0i32];
        let mut sb_vals = Vec::new();
        for i in 0..n {
            sb_vals.push(Some(format!("sb_{i}")));
            sb_off.push(sb_off.last().unwrap_or(&0) + 1);
        }
        let sb_list = ListArray::new(
            Arc::clone(&l_str_field),
            OffsetBuffer::new(ScalarBuffer::from(sb_off)),
            Arc::new(StringArray::from(sb_vals)),
            None,
        );
        let st_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::List(Arc::clone(&l_str_field)), false),
        ]);
        let st_a = Int32Array::from_iter_values(0..i32::try_from(n).unwrap_or(0));
        let st_arr = StructArray::new(
            st_fields.clone(),
            vec![Arc::new(st_a), Arc::new(sb_list)],
            None,
        );

        // 6. Map<Utf8, Int64?> with empty maps, null maps, and null values
        let map_entries_fields = Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Int64, true),
        ]);
        let map_struct_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(map_entries_fields.clone()),
            false,
        ));
        let mut map_keys_vec = Vec::new();
        let mut map_vals_vec = Vec::new();
        let mut map_offsets_vec = vec![0i32];
        let mut map_nulls_vec = Vec::new();
        for i in 0..n {
            if i % 9 == 0 {
                map_nulls_vec.push(false);
                map_offsets_vec.push(*map_offsets_vec.last().unwrap_or(&0));
            } else if i % 6 == 0 {
                map_nulls_vec.push(true);
                map_offsets_vec.push(*map_offsets_vec.last().unwrap_or(&0)); // empty map
            } else {
                map_nulls_vec.push(true);
                map_keys_vec.push(format!("k{i}"));
                map_vals_vec.push((i % 4 != 0).then_some(i as i64));
                map_offsets_vec.push(map_offsets_vec.last().unwrap_or(&0) + 1);
            }
        }
        let map_keys = StringArray::from_iter_values(map_keys_vec);
        let map_vals = Int64Array::from_iter(map_vals_vec);
        let map_entries = StructArray::new(
            map_entries_fields,
            vec![Arc::new(map_keys), Arc::new(map_vals)],
            None,
        );
        let map_arr = MapArray::new(
            Arc::clone(&map_struct_field),
            OffsetBuffer::new(ScalarBuffer::from(map_offsets_vec)),
            map_entries,
            Some(NullBuffer::new(BooleanBuffer::from(map_nulls_vec))),
            false,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("stripe", DataType::Int32, false),
            Field::new("l_i64", DataType::List(l_i64_field), true),
            Field::new("l_str", DataType::List(l_str_field), false),
            Field::new("l_l_i32", DataType::List(outer_item), false),
            Field::new("fsl_f32", DataType::FixedSizeList(fsl_field, 8), false),
            Field::new("st", DataType::Struct(st_fields), false),
            Field::new("m", DataType::Map(map_struct_field, false), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(id_arr),
                Arc::new(stripe_arr),
                Arc::new(l_i64_arr),
                Arc::new(l_str_arr),
                Arc::new(l_l_i32_arr),
                Arc::new(fsl_arr),
                Arc::new(st_arr),
                Arc::new(map_arr),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::ZSTD(Default::default()))
            .set_data_page_size_limit(512)
            .build();
        let mut out = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))
                .map_err(|e| vortex_err!("{e}"))?;
            writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
            writer.close().map_err(|e| vortex_err!("{e}"))?;
        }
        let bytes = Bytes::from(out);

        let cases: Vec<(&str, Expression, Vec<bool>)> = vec![
            ("0%", gt_eq(col("id"), lit(i32::MAX)), vec![false; n]),
            ("100%", gt_eq(col("id"), lit(0_i32)), vec![true; n]),
            (
                "50%",
                gt_eq(col("id"), lit(128_i32)),
                (0..n).map(|i| i >= 128).collect(),
            ),
            (
                "alternating_stripe",
                eq(col("stripe"), lit(1_i32)),
                (0..n).map(|i| i % 2 == 1).collect(),
            ),
        ];
        for (label, filter, mask_bools) in cases {
            assert_batches_equal(
                read_with_scandal(&bytes, Some(&filter))?,
                read_with_oracle(&bytes, Some(&BooleanArray::from(mask_bools)))?,
                label,
            )?;
        }
        Ok(())
    }
}

use std::sync::Arc;

use bytes::Bytes;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use scandal::io::{ObjectId, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, ColumnSelection, DeleteSource,
    EvidenceCost, FieldOrdinal, FieldPath, FieldSource, LazyNode, RowSet, SeekGranularity,
    ZoneSource,
};
use vortex_array::aggregate_fn::fns::nan_count::NanCount;

use crate::catalog::{
    DuckDbColumnDef, DuckDbColumnSegments, DuckDbRowGroupMeta, DuckDbSegmentDesc, DuckDbTableMeta,
};
use crate::deser::{DataBlockPointer, MetaBlockPointer, MetadataBlockStore};
use crate::format::DuckDbFile;
use crate::header::DEFAULT_BLOCK_ALLOC_SIZE;
use crate::plan::{DuckDbDeleteSource, DuckDbFieldSource};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbStats, DuckDbType};

use super::DuckDbRowGroupEvidence;

fn make_float_seg(has_null: bool, has_no_null: bool, min: f64, max: f64) -> DuckDbStats {
    DuckDbStats {
        has_null,
        has_no_null,
        distinct_count: 0,
        min_val: Some(DuckDbStatValue::F64(min)),
        max_val: Some(DuckDbStatValue::F64(max)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    }
}

#[test]
fn duckdb_float_zone_stats_derives_zero_nan_count_and_suppresses_nan_bounds() -> VortexResult<()> {
    let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);

    // 1. Finite float segments -> `nan_count == Some(0)` and `is_exact_constant()` works!
    let const_seg = make_float_seg(false, true, 12.5, 12.5);
    let const_zs = DuckDbStats::merge_row_group_zone_stats(&[const_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("constant float zone stats"))?;
    assert_eq!(const_zs.nan_count, Some(0));
    assert_eq!(const_zs.null_count, Some(0));
    assert!(
        const_zs.is_exact_constant(),
        "non-NaN constant float RowGroup must satisfy is_exact_constant()"
    );

    // 2. Segment containing `NaN` in `max_val` (DuckDB orders `NaN > +Inf`) -> bounds
    //    suppressed and `nan_count == None` so `NaN` rows are never dropped!
    let nan_seg = make_float_seg(false, true, 1.0, f64::NAN);
    let nan_zs = DuckDbStats::merge_row_group_zone_stats(&[nan_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("NaN float zone stats"))?;
    assert_eq!(nan_zs.min, None);
    assert_eq!(nan_zs.max, None);
    assert_eq!(nan_zs.nan_count, None);
    assert!(!nan_zs.is_exact);

    // 3. `+0.0` min widened to `-0.0` marks `is_exact = false` while keeping `nan_count = Some(0)`.
    let zero_seg = make_float_seg(false, true, 0.0, 0.0);
    let zero_zs = DuckDbStats::merge_row_group_zone_stats(&[zero_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("zero float zone stats"))?;
    assert_eq!(zero_zs.nan_count, Some(0));
    assert!(!zero_zs.is_exact);
    Ok(())
}

#[test]
fn duckdb_row_group_evidence_reports_io_cost_for_deferred_metadata_blocks() {
    let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let struct_dt = DType::struct_(
        [("a", col_dt.clone()), ("b", col_dt.clone())],
        Nullability::NonNullable,
    );
    let cols = vec![
        DuckDbColumnDef {
            name: "a".to_string(),
            duckdb_type: DuckDbType::BigInt,
            nullable: false,
            vortex_dtype: col_dt.clone(),
        },
        DuckDbColumnDef {
            name: "b".to_string(),
            duckdb_type: DuckDbType::BigInt,
            nullable: false,
            vortex_dtype: col_dt,
        },
    ];
    // Both columns point into unloaded metadata block 7 (`256 KiB`), deduplicating to 1 block read.
    let rg = DuckDbRowGroupMeta {
        row_start: 0,
        tuple_count: 2048,
        column_pointers: vec![
            MetaBlockPointer::new(7, 0),
            MetaBlockPointer::new(7 | (1 << 56), 4087),
        ],
        delete_pointers: Vec::new(),
        deleted_rows: None,
    };
    let table = Arc::new(DuckDbTableMeta::from_parts(
        "main".to_string(),
        "t".to_string(),
        2048,
        2048,
        MetaBlockPointer::default(),
        cols,
        struct_dt,
        vec![rg],
    ));
    let store = Arc::new(MetadataBlockStore::new(4088));

    // With `object_id` attached and block 7 absent from `store`, cost is `RequiresIo { 262_144 }`.
    let ev = DuckDbRowGroupEvidence::new(Arc::clone(&table), Arc::clone(&store), 0)
        .with_object_id(ObjectId(1));
    assert_eq!(
        ev.zone_stat_cost(&ColumnSelection::all()),
        Some(EvidenceCost::RequiresIo {
            estimated_bytes: usize::try_from(DEFAULT_BLOCK_ALLOC_SIZE).unwrap_or(0),
        })
    );

    // The second sub-block can continue into a cold block. Only the
    // first predicate is provably resident, despite sharing block 7.
    let mut block = vec![0xff; 4088 * 2];
    block[4088..4096].copy_from_slice(&8u64.to_le_bytes());
    store.insert(7, Bytes::from(block));
    assert_eq!(
        ev.zone_stat_cost(&ColumnSelection::from_indices(vec![FieldOrdinal(0)])),
        Some(EvidenceCost::InMemory)
    );
    assert!(matches!(
        ev.zone_stat_cost(&ColumnSelection::all()),
        Some(EvidenceCost::RequiresIo { .. })
    ));

    // Once the continuation is resident, the nonterminal first link
    // no longer implies I/O. Pricing needs no descriptor parsing.
    store.insert(8, Bytes::from(vec![0xff; 4088]));
    assert_eq!(
        ev.zone_stat_cost(&ColumnSelection::all()),
        Some(EvidenceCost::InMemory)
    );
}

#[test]
fn duckdb_uuid_zone_stats_preserve_rfc4122_ordering_across_sign_bit() -> VortexResult<()> {
    let bin_dt = DType::Binary(Nullability::Nullable);
    // Two RFC-4122 big-endian UUIDs spanning the sign-bit boundary (`0x7fff...` < `0x8000...`).
    let lo_uuid: u128 = 0x7fff_ffff_ffff_ffff_0000_0000_0000_0001;
    let hi_uuid: u128 = 0x8000_0000_0000_0000_0000_0000_0000_0002;
    // DuckDB stores UUIDs as signed `hugeint_t` with bit 127 flipped.
    let lo_raw = i128::from_ne_bytes((lo_uuid ^ (1u128 << 127)).to_ne_bytes());
    let hi_raw = i128::from_ne_bytes((hi_uuid ^ (1u128 << 127)).to_ne_bytes());
    assert!(lo_raw < hi_raw);

    let seg = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 2,
        min_val: Some(DuckDbStatValue::I128(lo_raw)),
        max_val: Some(DuckDbStatValue::I128(hi_raw)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    };
    let zs = DuckDbStats::merge_row_group_zone_stats(&[seg], &[], 2, &bin_dt, false)
        .ok_or_else(|| vortex_err!("uuid zone stats"))?;
    assert_eq!(zs.null_count, Some(0));
    assert_eq!(zs.nan_count, Some(0));
    assert!(zs.is_exact);
    assert_eq!(
        zs.min
            .as_ref()
            .and_then(|s| s.as_binary().value())
            .map(ByteBuffer::as_slice),
        Some(lo_uuid.to_be_bytes().as_slice())
    );
    assert_eq!(
        zs.max
            .as_ref()
            .and_then(|s| s.as_binary().value())
            .map(ByteBuffer::as_slice),
        Some(hi_uuid.to_be_bytes().as_slice())
    );

    // `UHugeInt` (`U128`) is decoded little-endian so bounds remain suppressed.
    let u128_seg = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 1,
        min_val: Some(DuckDbStatValue::U128(42)),
        max_val: Some(DuckDbStatValue::U128(42)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    };
    let u128_zs = DuckDbStats::merge_row_group_zone_stats(&[u128_seg], &[], 1, &bin_dt, false)
        .ok_or_else(|| vortex_err!("uhugeint zone stats"))?;
    assert_eq!(u128_zs.min, None);
    assert_eq!(u128_zs.max, None);
    assert!(!u128_zs.is_exact);
    Ok(())
}

#[test]
fn duckdb_delete_source_and_field_source_metadata_hints() {
    let deletes = DuckDbDeleteSource::new(RowSet::from_range(0..1));
    assert!(deletes.is_reusable_metadata());

    let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let struct_dt = DType::struct_([("a", col_dt.clone())], Nullability::NonNullable);
    let table = Arc::new(DuckDbTableMeta::from_parts(
        "main".to_string(),
        "t".to_string(),
        10,
        10,
        MetaBlockPointer::default(),
        vec![DuckDbColumnDef {
            name: "a".to_string(),
            duckdb_type: DuckDbType::BigInt,
            nullable: false,
            vortex_dtype: col_dt,
        }],
        struct_dt,
        vec![DuckDbRowGroupMeta {
            row_start: 0,
            tuple_count: 10,
            column_pointers: vec![MetaBlockPointer::default()],
            delete_pointers: Vec::new(),
            deleted_rows: None,
        }],
    ));
    let store = Arc::new(MetadataBlockStore::new(4088));
    let fields = DuckDbFieldSource::new(ObjectId(7), table, store, 0);
    assert_eq!(fields.seek_granularity(), Some(SeekGranularity::Row));
    assert_eq!(fields.object_ids(), Some(vec![ObjectId(7)]));
    assert!(fields.resident_field_plan(FieldOrdinal(0)).is_none());
}

#[test]
fn duckdb_file_summarizes_nan_count_and_visibility() -> VortexResult<()> {
    let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);
    let struct_dt = DType::struct_(
        [("clean", f64_dt.clone()), ("dirty", f64_dt.clone())],
        Nullability::NonNullable,
    );
    let make_file = |deleted_rows: Option<RowSet>| {
        let mut table = DuckDbTableMeta::from_parts(
            "main".to_string(),
            "t".to_string(),
            10,
            10,
            MetaBlockPointer::default(),
            vec![
                DuckDbColumnDef {
                    name: "clean".to_string(),
                    duckdb_type: DuckDbType::Double,
                    nullable: true,
                    vortex_dtype: f64_dt.clone(),
                },
                DuckDbColumnDef {
                    name: "dirty".to_string(),
                    duckdb_type: DuckDbType::Double,
                    nullable: true,
                    vortex_dtype: f64_dt.clone(),
                },
            ],
            struct_dt.clone(),
            vec![DuckDbRowGroupMeta {
                row_start: 0,
                tuple_count: 10,
                column_pointers: vec![MetaBlockPointer::default(), MetaBlockPointer::default()],
                delete_pointers: Vec::new(),
                deleted_rows,
            }],
        );
        table.table_stats = vec![
            Some(make_float_seg(false, true, 1.0, 2.0)),
            Some(make_float_seg(false, true, 1.0, f64::NAN)),
        ];
        let store = Arc::new(MetadataBlockStore::new(4088));
        let clean_seg = DuckDbSegmentDesc {
            row_start: 0,
            tuple_count: 10,
            block: DataBlockPointer {
                block_id: 0,
                offset: 0,
            },
            compression: DuckDbCompression::Uncompressed,
            stats: make_float_seg(false, true, 1.0, 2.0),
            overflow_blocks: Vec::new(),
            byte_size: None,
        };
        let dirty_seg = DuckDbSegmentDesc {
            stats: make_float_seg(false, true, 1.0, f64::NAN),
            ..clean_seg.clone()
        };
        table.insert_cached_column_segments(
            0,
            0,
            Arc::new(DuckDbColumnSegments {
                data: vec![clean_seg],
                validity: Vec::new(),
            }),
        );
        table.insert_cached_column_segments(
            0,
            1,
            Arc::new(DuckDbColumnSegments {
                data: vec![dirty_seg],
                validity: Vec::new(),
            }),
        );
        DuckDbFile::new(
            ObjectSpec::object_storage("test.duckdb", None),
            Arc::new(table),
            store,
        )
    };

    let clean_req = AggRequest::column(
        &struct_dt,
        &FieldPath::from_name("clean"),
        NanCount.bind(AggregateEmptyOptions),
    )?;
    let dirty_req = AggRequest::column(
        &struct_dt,
        &FieldPath::from_name("dirty"),
        NanCount.bind(AggregateEmptyOptions),
    )?;

    let plain = make_file(None);
    assert!(plain.proves_all_rows_visible());
    let plain_lazy: &dyn LazyNode = &plain;
    assert_eq!(
        plain_lazy
            .exact_summary(&clean_req)
            .and_then(|s| s.as_primitive().as_::<u64>()),
        Some(0)
    );
    assert!(plain_lazy.exact_summary(&dirty_req).is_none());

    let deleted = make_file(Some(RowSet::from_range(0..2)));
    assert!(!deleted.proves_all_rows_visible());
    let deleted_lazy: &dyn LazyNode = &deleted;
    assert_eq!(
        deleted_lazy
            .exact_summary(&clean_req)
            .and_then(|s| s.as_primitive().as_::<u64>()),
        Some(0)
    );
    assert!(deleted_lazy.exact_summary(&dirty_req).is_none());
    Ok(())
}

#[test]
fn duckdb_evidence_resident_proof_column_snapshot_and_single_hop_batched_bind() -> VortexResult<()>
{
    use futures::FutureExt;
    use scandal::io::{IoLimits, IoScheduler};
    use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
    use scandal::plan::{
        Emit, IoContext, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers, ZoneStatRequest, col,
        gt,
    };
    use vortex_array::VortexSessionExecute;
    use vortex_array::aggregate_fn::fns::{max::Max, min::Min};

    let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let struct_dt = DType::struct_(
        [("a", col_dt.clone()), ("b", col_dt.clone())],
        Nullability::NonNullable,
    );
    let table = Arc::new(DuckDbTableMeta::from_parts(
        "main".to_string(),
        "t".to_string(),
        10,
        10,
        MetaBlockPointer::default(),
        vec![
            DuckDbColumnDef {
                name: "a".to_string(),
                duckdb_type: DuckDbType::BigInt,
                nullable: false,
                vortex_dtype: col_dt.clone(),
            },
            DuckDbColumnDef {
                name: "b".to_string(),
                duckdb_type: DuckDbType::BigInt,
                nullable: false,
                vortex_dtype: col_dt,
            },
        ],
        struct_dt.clone(),
        vec![DuckDbRowGroupMeta {
            row_start: 0,
            tuple_count: 10,
            column_pointers: vec![MetaBlockPointer::new(1, 0), MetaBlockPointer::new(2, 0)],
            delete_pointers: Vec::new(),
            deleted_rows: None,
        }],
    ));
    let seg_for = |min: i64, max: i64| DuckDbSegmentDesc {
        row_start: 0,
        tuple_count: 10,
        block: DataBlockPointer {
            block_id: 0,
            offset: 0,
        },
        compression: DuckDbCompression::Uncompressed,
        stats: DuckDbStats {
            has_null: false,
            has_no_null: true,
            distinct_count: 10,
            min_val: Some(DuckDbStatValue::I64(min)),
            max_val: Some(DuckDbStatValue::I64(max)),
            min_is_exact: true,
            max_is_exact: true,
            max_string_length: None,
        },
        overflow_blocks: Vec::new(),
        byte_size: None,
    };
    table.insert_cached_column_segments(
        0,
        0,
        Arc::new(DuckDbColumnSegments {
            data: vec![seg_for(1, 5)],
            validity: Vec::new(),
        }),
    );
    table.insert_cached_column_segments(
        0,
        1,
        Arc::new(DuckDbColumnSegments {
            data: vec![seg_for(10, 20)],
            validity: Vec::new(),
        }),
    );
    let store = Arc::new(MetadataBlockStore::new(4088));
    let ev = Arc::new(DuckDbRowGroupEvidence::new(
        Arc::clone(&table),
        Arc::clone(&store),
        0,
    ));

    let a_expr = col("a").bind(&struct_dt)?;
    let b_expr = col("b").bind(&struct_dt)?;

    // 1. Driver-safe `resident_snapshot` serves only already-cached entries from `col_cache`
    //    without parsing descriptors, while `ev.resident_proof_column` loads & caches `a`.
    let snap = ev
        .resident_snapshot()
        .ok_or_else(|| vortex_err!("missing resident snapshot"))?;
    assert!(snap.resident_proof_column(Some(&a_expr))?.is_none());
    assert!(snap.resident_proof_column(Some(&b_expr))?.is_none());

    let col_a = ev
        .resident_proof_column(Some(&a_expr))?
        .ok_or_else(|| vortex_err!("missing resident proof column for a"))?;
    assert_eq!(col_a.bounds().len(), 1);
    assert!(snap.resident_proof_column(Some(&a_expr))?.is_some());
    assert!(snap.resident_proof_column(Some(&b_expr))?.is_none());

    // 2. Fresh evidence instance: batched `bind_zone_stats` binds all 4 slots across both columns.
    let ev_batch = Arc::new(DuckDbRowGroupEvidence::new(
        Arc::clone(&table),
        Arc::clone(&store),
        0,
    ));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let min_fn = Min.bind(NumericalAggregateOpts::default());
    let max_fn = Max.bind(NumericalAggregateOpts::default());
    let stat_dt = DType::Primitive(PType::I64, Nullability::Nullable);
    let bound = ev_batch
        .bind_zone_stats(
            &[
                ZoneStatRequest {
                    input: &a_expr,
                    agg: &min_fn,
                    stat_dtype: &stat_dt,
                },
                ZoneStatRequest {
                    input: &a_expr,
                    agg: &max_fn,
                    stat_dtype: &stat_dt,
                },
                ZoneStatRequest {
                    input: &b_expr,
                    agg: &min_fn,
                    stat_dtype: &stat_dt,
                },
                ZoneStatRequest {
                    input: &b_expr,
                    agg: &max_fn,
                    stat_dtype: &stat_dt,
                },
            ],
            &mut io,
        )
        .now_or_never()
        .ok_or_else(|| vortex_err!("batched bind_zone_stats did not finish"))??;
    let mut ctx = crate::DuckDbSession::new().create_execution_ctx();
    let values: Vec<Option<i64>> = bound
        .into_iter()
        .map(|arr| {
            let arr = arr.ok_or_else(|| vortex_err!("expected bound stat array"))?;
            Ok(arr.execute_scalar(0, &mut ctx)?.as_primitive().as_::<i64>())
        })
        .collect::<VortexResult<Vec<_>>>()?;
    assert_eq!(values, vec![Some(1), Some(5), Some(10), Some(20)]);

    // 3. Through `ScanWorker` with an uncached two-column predicate `a > b`, `bind_zone_stats`
    //    resolves both columns in a single compute hop and prunes the row group without decoding.
    #[derive(Debug)]
    struct NeverDecode {
        dtype: DType,
        reads_called: Arc<std::sync::atomic::AtomicBool>,
    }
    impl LeafNode for NeverDecode {
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn row_count(&self) -> u64 {
            10
        }
        fn reads(
            &self,
            _: &RowSet,
            _: &scandal::plan::ReadBuffers,
            _: &mut Vec<scandal::plan::IoRequest>,
        ) -> VortexResult<scandal::plan::ReadDiscovery> {
            self.reads_called
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Err(vortex_err!(
                "should prune via single-hop batched bind_zone_stats"
            ))
        }
        fn decode(
            &self,
            _: &RowSet,
            _: &ReadBuffers,
            _: &mut scandal::plan::DecodeContext<'_>,
        ) -> VortexResult<vortex_array::ArrayRef> {
            Err(vortex_err!(
                "should prune via single-hop batched bind_zone_stats"
            ))
        }
    }
    let run_pruned_scan = |filter: scandal::plan::BoundExpression| -> VortexResult<usize> {
        let reads_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ev_scan = Arc::new(DuckDbRowGroupEvidence::new(
            Arc::clone(&table),
            Arc::clone(&store),
            0,
        ));
        let plan = Arc::new(Plan::zoned(
            Arc::new(Plan::Leaf(Arc::new(NeverDecode {
                dtype: struct_dt.clone(),
                reads_called: Arc::clone(&reads_called),
            }))),
            ev_scan,
        ));
        let scan = Scan::builder(
            plan,
            ScanRequest::new(Some(filter), Emit::project_all(&struct_dt)),
            ScanOrder::RowOrdered,
        )?
        .start();
        let mut worker = scan.worker();
        let mut compute_hops = 0usize;
        for _ in 0..16 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    compute_hops += 1;
                    let res = std::thread::spawn(move || work.execute())
                        .join()
                        .map_err(|_| vortex_err!("compute thread panicked"))?;
                    worker.complete(res)?;
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
                other => return Err(vortex_err!("unexpected progress: {other:?}")),
            }
        }
        assert!(
            !reads_called.load(std::sync::atomic::Ordering::Relaxed),
            "should prune via single-hop batched bind_zone_stats"
        );
        assert_eq!(worker.stats().static_zones_pruned, 1);
        Ok(compute_hops)
    };
    let one_col_hops = run_pruned_scan(gt(col("a"), scandal::plan::lit(10_i64)).bind(&struct_dt)?)?;
    let two_col_hops = run_pruned_scan(gt(col("a"), col("b")).bind(&struct_dt)?)?;
    assert_eq!(
        two_col_hops, one_col_hops,
        "batched bind_zone_stats must not add per-slot/per-column compute hops"
    );
    Ok(())
}

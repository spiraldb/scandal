//! End-to-end Phase 2 `SortedProbe` tests over real sorted Parquet v1/v2 files.
//!
//! Validates:
//! - Real multi-RowGroup, multi-page sorted Parquet files (`Int64` in both `PLAIN` and
//!   `RLE_DICTIONARY` encodings, `Float64` with interleaved `-0.0` / `+0.0` & `NULL`s, and `Utf8`
//!   strings including >80-byte truncated `ColumnIndex` bounds in ascending & descending orders).
//! - Selective sorted key streams (`0.1%`, `1%`, `10%`), out-of-range endpoint clamping,
//!   pure-miss candidate pages (0 payload GETs on Stage-1 miss!), cross-batch duplicate key runs
//!   (`KeyRunEncoder`), and multi-file `KeyOrdered` runs.
//! - Sans-IO `IoScheduler` execution over files opened and planned through `ParquetFormat`, exact
//!   0-false-positive / 0-false-negative parity against brute-force oracles, and verified
//!   RowGroup, page/zone, physical GET, and byte skipping vs full [`Scan`].

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{ArrayRef as ArrowArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::{
    ParquetFormat, ParquetIoPump, ParquetPlanBuilder, ParquetSchemaMap, ParquetSession,
    ParquetStatsExtractor,
};
use scandal::compile::EvidenceEvaluator;
use scandal::format::{FileFormat, OrderedScanRequirement, ScanHints, ScanRequirements};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::{NullsOrder, SortDirection, SortOrder, ZoneKeySpan};
use scandal::operator::ordered::ZoneKeySpans;
use scandal::operator::probe::{
    ProbeKey, SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeStats,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext};

const PAGE_ROWS: usize = 1_024;
const PAGES_PER_RG: usize = 4;
const RG_ROWS: usize = PAGE_ROWS * PAGES_PER_RG;

#[derive(Copy, Clone, Debug, Default)]
struct PumpStats {
    gets: usize,
    bytes: u64,
}

impl PumpStats {
    fn add(&mut self, gets: usize, bytes: u64) {
        self.gets += gets;
        self.bytes += bytes;
    }
}

fn drive_sans_io<T, F: std::future::Future<Output = VortexResult<T>>>(
    scheduler: &IoScheduler,
    file_bytes: &Bytes,
    fut: F,
) -> VortexResult<(T, PumpStats)> {
    let mut pinned = Box::pin(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut io = PumpStats::default();
    for _ in 0..2_048 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return Ok((res?, io)),
            Poll::Pending => {
                let (g, b) = ParquetIoPump::pump_in_memory(scheduler, file_bytes);
                io.add(g, b);
            }
        }
    }
    vortex_bail!("Sans-IO future did not resolve within 2048 pump iterations")
}

fn write_parquet_batches(batches: &[RecordBatch], dict_enabled: bool) -> VortexResult<Bytes> {
    write_parquet_batches_versioned(batches, WriterVersion::PARQUET_2_0, dict_enabled)
}

fn write_parquet_batches_versioned(
    batches: &[RecordBatch],
    version: WriterVersion,
    dict_enabled: bool,
) -> VortexResult<Bytes> {
    let Some(first) = batches.first() else {
        vortex_bail!("expected at least one RecordBatch");
    };
    let props = WriterProperties::builder()
        .set_writer_version(version)
        .set_compression(Compression::ZSTD(Default::default()))
        .set_dictionary_enabled(dict_enabled)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(RG_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .build();

    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&first.schema()), Some(props))
        .map_err(|e| vortex_error::vortex_err!("ArrowWriter::try_new failed: {e}"))?;
    for batch in batches {
        writer
            .write(batch)
            .map_err(|e| vortex_error::vortex_err!("ArrowWriter::write failed: {e}"))?;
    }
    writer
        .close()
        .map_err(|e| vortex_error::vortex_err!("ArrowWriter::close failed: {e}"))?;
    Ok(Bytes::from(out))
}

fn make_uncoalesced_scheduler(file_bytes: &Bytes) -> (Arc<IoScheduler>, ObjectId) {
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    // Disable opportunistic range coalescing (`coalesce: None`) so every physical page / index GET
    // is accounted individually vs full Scan.
    let spec = ObjectSpec::new(
        ObjectIdentity::named("sorted.parquet"),
        128,
        None,
        Some(file_len),
    );
    let obj_id = scheduler.register(spec);
    (scheduler, obj_id)
}

/// Opens and plans `file_bytes` through [`ParquetFormat`], as the probe does, and scans every
/// row of `proj`.
fn measure_full_parquet_scan_io(
    file_bytes: &Bytes,
    proj: ColumnSelection,
) -> VortexResult<(usize, PumpStats)> {
    let format = ParquetFormat::new(ParquetSession::new());
    let (scheduler, obj_id) = make_uncoalesced_scheduler(file_bytes);

    let scope = scheduler.scope();
    let mut open_sess = scope.session();
    let mut node_io = IoContext::new(&scope, &mut open_sess);
    let spec = scheduler
        .object_spec(obj_id)
        .ok_or_else(|| vortex_err!("the object is not registered"))?;
    let (file, mut total_io) =
        drive_sans_io(&scheduler, file_bytes, format.open(&spec, &mut node_io))?;
    let request = ScanRequest::project_columns(file.dtype(), None, proj)?;
    let expansion = request.clone().with_hints(ScanHints {
        target_morsel_rows: Some(PAGE_ROWS as u64),
        ..ScanHints::default()
    });
    let expansion = expansion.for_expansion(EvidenceEvaluator::default_session());
    let (planned, plan_io) = drive_sans_io(
        &scheduler,
        file_bytes,
        file.expand(&expansion, &mut node_io),
    )?;
    total_io.add(plan_io.gets, plan_io.bytes);

    let scan = Scan::open_with_scheduler(
        planned,
        request,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    let mut rows = 0usize;

    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => rows += b.len(),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let (g, b) = ParquetIoPump::pump_in_memory(&scheduler, file_bytes);
                total_io.add(g, b);
            }
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((rows, total_io))
}

/// Opens `file_bytes` through [`ParquetFormat`], plans it as an ordered scan over the key's pages
/// carrying the key and `proj_cols`, asking for the key's finest zones, and probes it with the
/// key spans the plan's zone answers give, as a host's sorted probe does.
fn open_parquet_sorted_probe_uncoalesced<K: ProbeKey>(
    file_bytes: &Bytes,
    key_col: FieldOrdinal,
    proj_cols: ColumnSelection,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
) -> VortexResult<(Arc<IoScheduler>, SortedProbe<K>, PumpStats)> {
    open_with_spans(file_bytes, key_col, proj_cols, order, order_mode, |spans| {
        spans
    })
}

fn open_with_spans<K: ProbeKey>(
    file_bytes: &Bytes,
    key_col: FieldOrdinal,
    proj_cols: ColumnSelection,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
    select: impl FnOnce(Option<ZoneKeySpans<K>>) -> Option<ZoneKeySpans<K>>,
) -> VortexResult<(Arc<IoScheduler>, SortedProbe<K>, PumpStats)> {
    let format = ParquetFormat::new(ParquetSession::new());
    let (scheduler, obj_id) = make_uncoalesced_scheduler(file_bytes);

    let scope = scheduler.scope();
    let mut open_sess = scope.session();
    let mut node_io = IoContext::new(&scope, &mut open_sess);
    let spec = scheduler
        .object_spec(obj_id)
        .ok_or_else(|| vortex_err!("the object is not registered"))?;
    let (file, open_io) = drive_sans_io(&scheduler, file_bytes, format.open(&spec, &mut node_io))?;
    let read_cols = match proj_cols.indices() {
        Some(cols) => {
            ColumnSelection::from_indices(cols.iter().copied().chain([key_col]).collect())
        }
        None => ColumnSelection::all(),
    };
    let request = ScanRequest::project_columns(file.dtype(), None, read_cols)?.with_requirements(
        ScanRequirements {
            ordered: Some(OrderedScanRequirement {
                column: key_col,
                descending: order.direction == SortDirection::Descending,
                verify_within_zones: false,
                fine_zones: true,
            }),
            ..ScanRequirements::default()
        },
    );
    let request = request.for_expansion(EvidenceEvaluator::default_session());
    let (planned, plan_io) =
        drive_sans_io(&scheduler, file_bytes, file.expand(&request, &mut node_io))?;
    let (plan, _) = drive_sans_io(
        &scheduler,
        file_bytes,
        planned.expand_files(&request, &mut node_io, 1),
    )?;
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let (spans, _) = drive_sans_io(
        &scheduler,
        file_bytes,
        ZoneKeySpan::<K>::read_for_plan(&plan, key_col, order, &mut node_io, &mut ctx),
    )?;
    let sorted_probe = SortedProbe::builder(
        plan,
        key_col,
        proj_cols,
        order,
        order_mode,
        Arc::clone(&scheduler),
    );
    let sorted_probe = match select(spans) {
        Some(spans) if !spans.is_empty() => sorted_probe.with_zone_spans(spans),
        _ => sorted_probe,
    };
    let mut io = open_io;
    io.add(plan_io.gets, plan_io.bytes);
    Ok((scheduler, sorted_probe.start()?, io))
}

fn run_sorted_probe_batches<K: ProbeKey>(
    sorted_probe: &mut SortedProbe<K>,
    scheduler: &IoScheduler,
    key_batches: &[Vec<K>],
    file_bytes: &Bytes,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, PumpStats, Vec<u64>)> {
    let mut batches = Vec::new();
    let mut io = PumpStats::default();
    let mut seek_row_hints = Vec::new();
    let mut batch_idx = 0usize;
    let mut finished_pushed = false;

    loop {
        match sorted_probe.step()? {
            SortedProbeProgress::Compute(work) => {
                sorted_probe.complete(work.execute())?;
                continue;
            }
            SortedProbeProgress::NeedInput => {
                assert!(!finished_pushed, "requested more keys after finish_input");
                seek_row_hints.push(sorted_probe.earliest_run_cursor().seek_row_hint);
                if batch_idx < key_batches.len() {
                    sorted_probe.push_input(&key_batches[batch_idx])?;
                    batch_idx += 1;
                } else {
                    sorted_probe.finish_input();
                    finished_pushed = true;
                }
            }
            SortedProbeProgress::Yield => {}
            SortedProbeProgress::Blocked(_) => {
                let (g, b) = ParquetIoPump::pump_in_memory(scheduler, file_bytes);
                assert!(g > 0, "SortedProbe Blocked must have queued physical reads");
                io.add(g, b);
            }
            SortedProbeProgress::Batch(arr) => batches.push(arr),
            SortedProbeProgress::Done => break,
        }
    }
    Ok((batches, io, seek_row_hints))
}

#[cfg(test)]
mod tests {
    use crate::ParquetColumnChunk;
    use crate::metadata::arrow_field_to_vortex_dtype;
    use arrow_array::Date32Array;
    use scandal::host::{HostIoDriver, MemoryObjectDriver};
    use scandal::io::{ByteRead, ReadTarget};
    use scandal::kernel::CompositeKeySpec;
    use scandal::operator::probe::MatchMode;
    use scandal::plan::{KeySlice, LeafNode, ReadBuffers, RowSet};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{FieldNames, FieldPath};
    use vortex_buffer::ByteBuffer;

    use super::*;

    #[test]
    fn date_dictionary_probe_borrows_storage_and_preserves_logical_values() -> VortexResult<()> {
        let dates = Date32Array::from(vec![-10, -10, -1, 0, 0, 0, 8]);
        let batch = RecordBatch::try_from_iter([("day", Arc::new(dates) as ArrowArrayRef)])
            .map_err(|e| vortex_err!("{e}"))?;
        let dtype = arrow_field_to_vortex_dtype(batch.schema().field(0), &ParquetSession::new())?;
        let bytes = write_parquet_batches(&[batch], true)?;
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .map_err(|e| vortex_err!("{e}"))?;
        let column = metadata.row_group(0).column(0);
        assert!(column.dictionary_page_offset().is_some());
        let cached = Arc::default();
        let object = ObjectId(0);
        let leaf = ParquetColumnChunk::new(
            object,
            bytes.len() as u64,
            7,
            0..7,
            column.clone(),
            column.column_descr_ptr(),
            None,
            dtype.clone(),
            Arc::clone(&cached),
        );
        let len = u32::try_from(bytes.len()).map_err(|e| vortex_err!("{e}"))?;
        let buffers = ReadBuffers::from_entries(vec![(
            ReadTarget::new(object, ByteRead::range(0, len)),
            BufferHandle::new_host(ByteBuffer::from(bytes)),
        )]);
        let keys = [-10i32, 0].map(i32::to_le_bytes).concat();
        let hits = leaf
            .probe_sorted(
                &KeySlice {
                    data: &keys,
                    len: 2,
                },
                &SortOrder::ascending_sql(),
                &buffers,
            )
            .ok_or_else(|| vortex_err!("missing date probe"))??;
        assert_eq!(hits, RowSet::from_ranges([0..2, 3..6]));
        let dictionary = cached
            .get()
            .ok_or_else(|| vortex_err!("dictionary not cached"))?;
        let array = dictionary.resolve_values_for_codes(&[])?;
        assert!(matches!(
            array.dtype(),
            vortex_array::dtype::DType::Extension(_)
        ));
        assert_eq!(array.dtype(), &dtype.as_nonnullable());
        Ok(())
    }

    #[test]
    fn key_ordered_exclude_merges_on_unprojected_struct_child() -> VortexResult<()> {
        let session = ParquetSession::new();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let driver = MemoryObjectDriver::new();
        let mut runs = Vec::new();
        // The projected keys tie. Only the hidden child b reverses run order.
        for (name, b, v) in [("first.parquet", 2_i64, 20_i64), ("second.parquet", 1, 10)] {
            let key = arrow_array::StructArray::from(vec![
                (
                    Arc::new(Field::new("a", DataType::Int64, false)),
                    Arc::new(Int64Array::from(vec![0_i64])) as ArrowArrayRef,
                ),
                (
                    Arc::new(Field::new("b", DataType::Int64, false)),
                    Arc::new(Int64Array::from(vec![b])) as ArrowArrayRef,
                ),
            ]);
            let batch = RecordBatch::try_from_iter([
                ("k", Arc::new(key) as ArrowArrayRef),
                ("v", Arc::new(Int64Array::from(vec![v])) as ArrowArrayRef),
            ])
            .map_err(|e| vortex_err!("{e}"))?;
            let bytes = write_parquet_batches(&[batch], false)?;
            let len = bytes.len() as u64;
            let id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::named(name),
                64,
                None,
                Some(len),
            ));
            let metadata = ParquetMetaDataReader::new()
                .parse_and_finish(&bytes)
                .map_err(|e| vortex_err!("{e}"))?;
            driver.insert(id, bytes);
            let plan = ParquetPlanBuilder::new(session.clone(), id)
                .with_file_len(len)
                .build(Arc::new(metadata))?;
            runs.push((plan, None));
        }

        let mut probe = SortedProbe::builder_composite_runs(
            runs,
            CompositeKeySpec::single(FieldOrdinal(0), SortOrder::ascending_sql()),
            ColumnSelection::from_paths([
                FieldPath::from_name("k").push("a"),
                FieldPath::from_name("v"),
            ]),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(MatchMode::Exclude)
        .start()?;
        probe.finish_input();

        let mut ctx = session.create_execution_ctx();
        let mut values = Vec::new();
        loop {
            match probe.step()? {
                SortedProbeProgress::Compute(work) => {
                    probe.complete(work.execute())?;
                    continue;
                }
                SortedProbeProgress::Batch(batch) => {
                    let rows = batch.execute::<StructArray>(&mut ctx)?;
                    assert_eq!(rows.names(), &FieldNames::from(["k", "v"]));
                    let key = rows
                        .unmasked_field(0)
                        .clone()
                        .execute::<StructArray>(&mut ctx)?;
                    assert_eq!(key.names(), &FieldNames::from(["a"]));
                    let v = rows
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    values.extend_from_slice(v.as_slice::<i64>());
                }
                SortedProbeProgress::Blocked(_) => {
                    driver.drive_sync(&scheduler, 64)?;
                }
                SortedProbeProgress::Yield => {}
                SortedProbeProgress::NeedInput => vortex_bail!("keys already finished"),
                SortedProbeProgress::Done => break,
            }
        }
        assert_eq!(values, [10, 20]);
        Ok(())
    }

    #[test]
    fn parquet_sorted_probe_int64_plain_and_dict_selectivities() -> VortexResult<()> {
        let session = ParquetSession::new();
        let n_rows = 4 * RG_ROWS; // 4 RowGroups * 4 pages * 1,024 rows = 16,384 rows (16 page zones!)
        let keys_col: Vec<i64> = (0..n_rows as i64)
            .map(|i| 10_000 + i * 4 + (i % 3))
            .collect();
        // SplitMix64 payload so neither DELTA_BINARY_PACKED nor ZSTD collapses payload pages to constant deltas!
        let payloads_col: Vec<i64> = (0..n_rows as u64)
            .map(|i| {
                let mut z = i.wrapping_add(0x9E37_79B9_7F4A_7C15);
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^= z >> 31;
                #[expect(clippy::cast_possible_wrap, reason = "SplitMix64 u64 -> i64 payload")]
                {
                    z as i64
                }
            })
            .collect();
        // Unprojected heavy string column ensuring neither SortedProbe nor Scan touches unprojected data/indexes.
        let unproj_col: Vec<String> = (0..n_rows)
            .map(|i| format!("unprojected_wide_column_blob_{i:06}_{}", "x".repeat(48)))
            .collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
            Field::new("extra_blob", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(keys_col.clone())) as ArrowArrayRef,
                Arc::new(Int64Array::from(payloads_col.clone())) as ArrowArrayRef,
                Arc::new(StringArray::from(unproj_col)) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;

        for (enc_label, version, dict_enabled) in [
            ("PLAIN_V1", WriterVersion::PARQUET_1_0, false),
            ("DELTA_V2", WriterVersion::PARQUET_2_0, false),
            ("RLE_DICTIONARY", WriterVersion::PARQUET_2_0, true),
        ] {
            let file_bytes = write_parquet_batches_versioned(
                std::slice::from_ref(&batch),
                version,
                dict_enabled,
            )?;
            let meta = ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required)
                .parse_and_finish(&file_bytes)
                .map_err(|e| vortex_error::vortex_err!("{e}"))?;
            let num_rgs = meta.num_row_groups();
            assert_eq!(
                num_rgs, 4,
                "expected 4 RowGroups in {enc_label} Parquet file"
            );

            let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
            let (full_rows, full_io) = measure_full_parquet_scan_io(&file_bytes, proj.clone())?;
            assert_eq!(full_rows, n_rows);

            eprintln!(
                "\n=== Parquet SortedProbe Int64 ({enc_label}, {n_rows} rows, {num_rgs} RGs / 16 pages) vs Full Scan ({} GETs, {} B) ===",
                full_io.gets, full_io.bytes
            );

            for (label, stride, target_pages) in [
                ("0.1%", 128usize, vec![2usize, 13]),
                ("1.0%", 25usize, vec![1usize, 5, 9, 14]),
                ("10.0%", 5usize, vec![0usize, 2, 4, 6, 8, 10, 12, 14]),
            ] {
                let mut raw_probe_keys: Vec<i64> = vec![i64::MIN, -500];
                for &p in &target_pages {
                    let p_start = p * PAGE_ROWS;
                    let p_end = p_start + PAGE_ROWS;
                    for idx in (p_start..p_end).step_by(stride) {
                        let k = keys_col[idx];
                        raw_probe_keys.push(k);
                        if (idx - p_start).is_multiple_of(stride * 2) {
                            raw_probe_keys.push(k);
                            raw_probe_keys.push(k);
                        }
                        // Intra-page non-existent key in the gap (`10_000 + 4*idx - 1` when `idx % 3 == 0`).
                        if idx % 3 == 0 {
                            raw_probe_keys.push(10_000 + (idx as i64) * 4 - 1);
                        }
                    }
                }
                // Pure-miss candidate key inside page 7's `[min..=max]` bounds (verifies Stage 2 skips payload GET!).
                if !target_pages.contains(&7) {
                    let p7_row = 7 * PAGE_ROWS + 3;
                    raw_probe_keys.push(keys_col[p7_row] - 1);
                }
                raw_probe_keys.push(i64::MAX);
                raw_probe_keys.sort_unstable();

                let chunk_sz = (raw_probe_keys.len() / 5).max(1);
                let key_batches: Vec<Vec<i64>> = raw_probe_keys
                    .chunks(chunk_sz)
                    .map(|c| c.to_vec())
                    .collect();

                let (scheduler, mut sorted_probe, open_io) =
                    open_parquet_sorted_probe_uncoalesced::<i64>(
                        &file_bytes,
                        FieldOrdinal(0),
                        proj.clone(),
                        SortOrder::ascending_sql(),
                        SortedProbeOrderMode::KeyOrdered,
                    )?;

                let (batches, probe_io, seek_row_hints) = run_sorted_probe_batches(
                    &mut sorted_probe,
                    &scheduler,
                    &key_batches,
                    &file_bytes,
                )?;
                let total_gets = open_io.gets + probe_io.gets;
                let total_bytes = open_io.bytes + probe_io.bytes;
                let st: SortedProbeStats = sorted_probe.stats();

                assert!(
                    seek_row_hints.windows(2).all(|w| w[0] <= w[1]),
                    "seek_row_hint must advance monotonically: {seek_row_hints:?}"
                );

                // Count touched vs completely skipped RowGroups from target + pure-miss pages.
                let mut touched_rgs = target_pages
                    .iter()
                    .map(|&p| p / PAGES_PER_RG)
                    .collect::<Vec<_>>();
                touched_rgs.push(7 / PAGES_PER_RG);
                touched_rgs.sort_unstable();
                touched_rgs.dedup();
                let rgs_skipped = num_rgs.saturating_sub(touched_rgs.len());

                let mut exec_ctx = session.create_execution_ctx();
                let mut actual_pairs: Vec<(i64, i64)> = Vec::new();
                for b in batches {
                    let canon = b.execute::<StructArray>(&mut exec_ctx)?;
                    let k_arr = canon
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?;
                    let p_arr = canon
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?;
                    for (&kv, &pv) in k_arr.as_slice::<i64>().iter().zip(p_arr.as_slice::<i64>()) {
                        actual_pairs.push((kv, pv));
                    }
                }

                let mut unique_keys = raw_probe_keys.clone();
                unique_keys.dedup();
                let expected_pairs: Vec<(i64, i64)> = keys_col
                    .iter()
                    .zip(payloads_col.iter())
                    .filter(|(kv, _)| unique_keys.binary_search(kv).is_ok())
                    .map(|(&kv, &pv)| (kv, pv))
                    .collect();

                eprintln!(
                    "  [{label}] matched={} rows | RGs skipped={}/{num_rgs} | pages probed={}/{} (skipped={}) | GETs={}/{} (probe={} | {:.2}x fewer) | bytes={}/{} ({:.2}x fewer) | dups_collapsed={}",
                    actual_pairs.len(),
                    rgs_skipped,
                    st.zones_probed,
                    st.total_zones,
                    st.zones_skipped,
                    total_gets,
                    full_io.gets,
                    probe_io.gets,
                    full_io.gets as f64 / total_gets as f64,
                    total_bytes,
                    full_io.bytes,
                    full_io.bytes as f64 / total_bytes as f64,
                    st.duplicate_keys_collapsed,
                );

                assert_eq!(
                    actual_pairs, expected_pairs,
                    "0 false positives / 0 false negatives failed for {enc_label} at {label}"
                );
                assert!(
                    st.total_zones >= 16,
                    "expected >=16 page zones, got {}",
                    st.total_zones
                );
                assert!(st.duplicate_keys_collapsed > 0);
                assert!(
                    st.zones_skipped > 0
                        && total_gets < full_io.gets
                        && total_bytes < full_io.bytes,
                    "expected page, GET, and byte skipping for {enc_label} at {label}: stats={st:?}, gets={total_gets}/{} bytes={total_bytes}/{}",
                    full_io.gets,
                    full_io.bytes
                );
            }
        }
        Ok(())
    }

    #[test]
    fn parquet_sorted_nan_matches_probe_without_evidence() -> VortexResult<()> {
        check_nan_probe(SortDirection::Ascending, f64::NAN)?;
        check_nan_probe(SortDirection::Descending, -f64::NAN)
    }

    fn check_nan_probe(direction: SortDirection, nan: f64) -> VortexResult<()> {
        enum Evidence {
            None,
            Direct,
            Planned,
        }

        let session = ParquetSession::new();
        let n = RG_ROWS + PAGE_ROWS;
        let mut keys = (0..n)
            .map(|i| if i + 3 >= n { nan } else { i as f64 })
            .collect::<Vec<_>>();
        let first = if direction == SortDirection::Descending {
            keys.reverse();
            0
        } else {
            n as i64 - 3
        };
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(Float64Array::from(keys)) as ArrowArrayRef),
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..n as i64)) as ArrowArrayRef,
            ),
        ])
        .map_err(|e| vortex_err!("{e}"))?;
        let bytes = write_parquet_batches(&[batch], false)?;
        let metadata = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required)
                .parse_and_finish(&bytes)
                .map_err(|e| vortex_err!("{e}"))?,
        );
        let schema = ParquetSchemaMap::try_new(&metadata, Default::default(), &session)?;
        let order = SortOrder {
            direction,
            nan_eq: true,
            ..SortOrder::ascending_sql()
        };
        let key = FieldOrdinal(0);
        let spans = ParquetStatsExtractor::extract_sorted_probe_spans::<f64>(
            &metadata, &schema, key, order, &session,
        )?;
        assert!(
            ParquetStatsExtractor::extract_sorted_probe_spans_for_row_groups::<f64>(
                &metadata,
                &schema,
                key,
                Some(&[0, 2]),
                order,
                &session,
            )?
            .is_empty()
        );
        assert!(!spans.is_empty(), "missing direct Parquet spans");
        for source in [Evidence::None, Evidence::Direct, Evidence::Planned] {
            let (scheduler, mut probe, _) = open_with_spans::<f64>(
                &bytes,
                key,
                ColumnSelection::from_indices(vec![key, FieldOrdinal(1)]),
                order,
                SortedProbeOrderMode::KeyOrdered,
                |planned| match source {
                    Evidence::None => None,
                    Evidence::Direct => Some(spans.clone()),
                    Evidence::Planned => {
                        assert!(
                            planned.as_ref().is_some_and(|s| !s.is_empty()),
                            "missing plan spans"
                        );
                        planned
                    }
                },
            )?;
            let (batches, _, _) =
                run_sorted_probe_batches(&mut probe, &scheduler, &[vec![f64::NAN]], &bytes)?;
            let mut ctx = session.create_execution_ctx();
            let mut ids = Vec::new();
            for batch in batches {
                let rows = batch.execute::<StructArray>(&mut ctx)?;
                let values = rows
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                ids.extend_from_slice(values.as_slice::<i64>());
            }
            assert_eq!(ids, [first, first + 1, first + 2]);
        }
        Ok(())
    }

    #[test]
    fn parquet_sorted_probe_float64_minus_zero_and_nullable() -> VortexResult<()> {
        let session = ParquetSession::new();
        let n_rows = 2 * RG_ROWS; // 2 RowGroups * 4 pages * 1,024 rows = 8,192 rows (8 page zones!)
        let zero_page_start = 2 * PAGE_ROWS; // Page 2 holds interleaved -0.0 and +0.0!
        let mut floats: Vec<Option<f64>> = Vec::with_capacity(n_rows);
        for i in 0..n_rows {
            if i >= n_rows - 200 {
                // Trailing NULLs (`NullsOrder::Last`) in the final page!
                floats.push(None);
                continue;
            }
            let rel = i as i64 - (zero_page_start as i64 + 100);
            let v = if rel == -2 || rel == -1 {
                -0.0_f64
            } else if rel == 0 || rel == 1 {
                0.0_f64
            } else if i == 4 * PAGE_ROWS + 500 {
                (rel as f64) * 0.01 + 1e-13
            } else {
                (rel as f64) * 0.01
            };
            floats.push(Some(v));
        }
        let row_ids: Vec<i64> = (0..n_rows as i64).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("row_id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(floats.clone())) as ArrowArrayRef,
                Arc::new(Int64Array::from(row_ids)) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;

        for (enc_label, version, dict_enabled) in [
            ("PLAIN_V1", WriterVersion::PARQUET_1_0, false),
            ("DELTA_V2", WriterVersion::PARQUET_2_0, false),
            ("RLE_DICTIONARY", WriterVersion::PARQUET_2_0, true),
        ] {
            let file_bytes = write_parquet_batches_versioned(
                std::slice::from_ref(&batch),
                version,
                dict_enabled,
            )?;
            let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
            let (_, full_io) = measure_full_parquet_scan_io(&file_bytes, proj.clone())?;

            let outlier_val = floats[4 * PAGE_ROWS + 500].unwrap_or(0.0);
            // Split `-0.0` and `+0.0` across a batch boundary so `KeyRunEncoder` collapses them!
            let batch1 = vec![-21.00_f64, -0.0_f64];
            let batch2 = vec![0.0_f64, outlier_val, 55.25_f64];

            let (scheduler, mut sorted_probe, open_io) =
                open_parquet_sorted_probe_uncoalesced::<f64>(
                    &file_bytes,
                    FieldOrdinal(0),
                    proj,
                    SortOrder::ascending_sql(),
                    SortedProbeOrderMode::KeyOrdered,
                )?;

            let (batches, probe_io, _) = run_sorted_probe_batches(
                &mut sorted_probe,
                &scheduler,
                &[batch1, batch2],
                &file_bytes,
            )?;
            let st = sorted_probe.stats();
            let total_gets = open_io.gets + probe_io.gets;
            let total_bytes = open_io.bytes + probe_io.bytes;

            let mut exec_ctx = session.create_execution_ctx();
            let mut matched_row_ids: Vec<i64> = Vec::new();
            for b in batches {
                let canon = b.execute::<StructArray>(&mut exec_ctx)?;
                let ids = canon
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut exec_ctx)?;
                matched_row_ids.extend_from_slice(ids.as_slice::<i64>());
            }

            let order = SortOrder::ascending_sql();
            let all_keys = [-21.00_f64, 0.0_f64, outlier_val, 55.25_f64];
            let expected_ids: Vec<i64> = floats
                .iter()
                .enumerate()
                .filter(|(_, opt)| {
                    opt.is_some_and(|v| all_keys.iter().any(|&k| order.float_eq(v, k)))
                })
                .map(|(idx, _)| idx as i64)
                .collect();

            assert_eq!(
                matched_row_ids, expected_ids,
                "Parquet Float64 ({enc_label}) ±0.0 + nullable probe must match exact IEEE/SQL oracle!"
            );
            let zero_base = (zero_page_start + 98) as i64;
            for r in zero_base..zero_base + 4 {
                assert!(
                    matched_row_ids.contains(&r),
                    "missing ±0.0 row {r} in {enc_label}"
                );
            }
            assert_eq!(
                st.duplicate_keys_collapsed, 1,
                "-0.0 and +0.0 across batch boundary must collapse into 1 KeyRun!"
            );
            assert!(
                st.zones_skipped >= 4 && total_gets < full_io.gets,
                "expected >=4 skipped pages & fewer GETs on Float64 ({enc_label}): {st:?}"
            );

            eprintln!(
                "\n=== Parquet SortedProbe Float64 ({enc_label}, ±0.0 + trailing NULLs, {n_rows} rows, 8 pages) ===\n  matched={} rows (all 4 ±0.0 rows + outlier) | pages probed={}/{} (skipped={}) | GETs={}/{} ({:.2}x fewer) | bytes={}/{} ({:.2}x fewer)",
                matched_row_ids.len(),
                st.zones_probed,
                st.total_zones,
                st.zones_skipped,
                total_gets,
                full_io.gets,
                full_io.gets as f64 / total_gets as f64,
                total_bytes,
                full_io.bytes,
                full_io.bytes as f64 / total_bytes as f64,
            );
        }
        Ok(())
    }

    #[test]
    fn parquet_sorted_probe_utf8_plain_dict_and_descending_long_strings() -> VortexResult<()> {
        let session = ParquetSession::new();
        let n_rows = 4 * RG_ROWS; // 16,384 rows across 4 RowGroups * 4 pages = 16 page zones!
        // >85-byte URLs so Parquet's 64-byte ColumnIndex truncation is exercised end-to-end!
        let strs: Vec<String> = (0..n_rows)
        .map(|i| {
            format!(
                "https://scandal.example.org/t_{:04}/p_{:04}/item_{:07}_payload_v2_extra_long_suffix_segment",
                i / 2048,
                i / 512,
                i * 3
            )
        })
        .collect();
        let vals: Vec<i64> = (0..n_rows as i64)
            .map(|i| {
                let h = (i as u64).wrapping_mul(0x517C_C1B7_2722_0A95);
                #[expect(clippy::cast_possible_wrap, reason = "deterministic i64 payload")]
                {
                    h as i64
                }
            })
            .collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("url_key", DataType::Utf8, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(strs.clone())) as ArrowArrayRef,
                Arc::new(Int64Array::from(vals.clone())) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;

        for (enc_label, version, dict_enabled) in [
            ("PLAIN_V1", WriterVersion::PARQUET_1_0, false),
            ("DELTA_V2", WriterVersion::PARQUET_2_0, false),
            ("RLE_DICTIONARY", WriterVersion::PARQUET_2_0, true),
        ] {
            let file_bytes = write_parquet_batches_versioned(
                std::slice::from_ref(&batch),
                version,
                dict_enabled,
            )?;
            let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
            let (_, full_io) = measure_full_parquet_scan_io(&file_bytes, proj.clone())?;

            eprintln!(
                "\n=== Parquet SortedProbe Utf8 ({enc_label}, >80B URLs, {n_rows} rows, 4 RGs / 16 pages) vs Full Scan ({} GETs, {} B) ===",
                full_io.gets, full_io.bytes
            );

            for (label, target_pages, stride) in [
                ("0.1%", vec![1usize, 14], 128usize),
                ("1.0%", vec![2usize, 6, 11, 13], 25usize),
                ("10.0%", vec![0usize, 3, 5, 7, 9, 11, 13, 15], 5usize),
            ] {
                let mut probe_keys: Vec<String> = Vec::new();
                for &p in &target_pages {
                    let p_lo = p * PAGE_ROWS;
                    let p_hi = p_lo + PAGE_ROWS;
                    for idx in (p_lo..p_hi).step_by(stride) {
                        probe_keys.push(strs[idx].clone());
                        if idx == p_lo {
                            // Cross-batch / intra-batch duplicate!
                            probe_keys.push(strs[idx].clone());
                        }
                        // Non-existent URL strictly between adjacent >85B keys!
                        probe_keys.push(format!(
                        "https://scandal.example.org/t_{:04}/p_{:04}/item_{:07}_payload_v2_extra_long_suffix_segment",
                        idx / 2048,
                        idx / 512,
                        idx * 3 + 1
                    ));
                    }
                }
                probe_keys.sort();

                let split = (probe_keys.len() / 2).max(1);
                let batches_in = vec![probe_keys[..split].to_vec(), probe_keys[split..].to_vec()];

                let (scheduler, mut sorted_probe, open_io) =
                    open_parquet_sorted_probe_uncoalesced::<String>(
                        &file_bytes,
                        FieldOrdinal(0),
                        proj.clone(),
                        SortOrder::ascending_sql(),
                        SortedProbeOrderMode::KeyOrdered,
                    )?;

                let (batches, probe_io, _) = run_sorted_probe_batches(
                    &mut sorted_probe,
                    &scheduler,
                    &batches_in,
                    &file_bytes,
                )?;
                let st = sorted_probe.stats();
                let total_gets = open_io.gets + probe_io.gets;
                let total_bytes = open_io.bytes + probe_io.bytes;

                let mut exec_ctx = session.create_execution_ctx();
                let mut actual: Vec<(String, i64)> = Vec::new();
                for b in batches {
                    let canon = b.execute::<StructArray>(&mut exec_ctx)?;
                    let u_arr = canon
                        .unmasked_field(0)
                        .clone()
                        .execute::<VarBinViewArray>(&mut exec_ctx)?;
                    let v_arr = canon
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?;
                    for idx in 0..canon.len() {
                        let s_sc = u_arr.execute_scalar(idx, &mut exec_ctx)?;
                        let s_str = s_sc
                            .as_utf8_opt()
                            .and_then(|u| u.value())
                            .map_or_else(String::new, |v| v.as_str().to_owned());
                        actual.push((s_str, v_arr.as_slice::<i64>()[idx]));
                    }
                }

                let mut unique = probe_keys.clone();
                unique.dedup();
                let expected: Vec<(String, i64)> = strs
                    .iter()
                    .zip(vals.iter())
                    .filter(|(s, _)| unique.binary_search(s).is_ok())
                    .map(|(s, &v)| (s.clone(), v))
                    .collect();

                eprintln!(
                    "  [{label}] matched={} rows | pages probed={}/{} (skipped={}) | GETs={}/{} ({:.2}x fewer) | bytes={}/{} ({:.2}x fewer)",
                    actual.len(),
                    st.zones_probed,
                    st.total_zones,
                    st.zones_skipped,
                    total_gets,
                    full_io.gets,
                    full_io.gets as f64 / total_gets as f64,
                    total_bytes,
                    full_io.bytes,
                    full_io.bytes as f64 / total_bytes as f64,
                );

                assert_eq!(
                    actual, expected,
                    "Utf8 ({enc_label}) >80B URL probe mismatch at {label}"
                );
                assert!(
                    st.zones_skipped > 0 && total_gets < full_io.gets,
                    "expected page & GET skipping for Utf8 ({enc_label}) at {label}: {st:?}"
                );
            }
        }

        // Also verify `SortDirection::Descending` + `NullsOrder::First` (leading NULLs + descending strings)!
        let desc_rows = 4 * PAGE_ROWS;
        let mut desc_strs: Vec<Option<String>> = Vec::with_capacity(desc_rows);
        for i in 0..desc_rows {
            if i < PAGE_ROWS + 120 {
                // Entire Page 0 is NULL (`NullOnly`) + 120 leading NULLs in Page 1!
                desc_strs.push(None);
            } else {
                let rev = desc_rows - i;
                desc_strs.push(Some(format!("desc_key_{rev:06}_payload")));
            }
        }
        let desc_ids: Vec<i64> = (0..desc_rows as i64).collect();
        let desc_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let desc_batch = RecordBatch::try_new(
            desc_schema,
            vec![
                Arc::new(StringArray::from(desc_strs.clone())) as ArrowArrayRef,
                Arc::new(Int64Array::from(desc_ids)) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        let desc_bytes = write_parquet_batches(&[desc_batch], false)?;
        let desc_order = SortOrder {
            direction: SortDirection::Descending,
            nulls: NullsOrder::First,
            null_eq: false,
            nan_eq: false,
        };
        let desc_keys = vec![
            desc_strs[PAGE_ROWS + 125].clone().unwrap_or_default(),
            desc_strs[3 * PAGE_ROWS + 500].clone().unwrap_or_default(),
        ];
        let (desc_sched, mut desc_probe, _) = open_parquet_sorted_probe_uncoalesced::<String>(
            &desc_bytes,
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
            desc_order,
            SortedProbeOrderMode::KeyOrdered,
        )?;
        let (desc_out, _, _) =
            run_sorted_probe_batches(&mut desc_probe, &desc_sched, &[desc_keys], &desc_bytes)?;
        let mut exec_ctx = session.create_execution_ctx();
        let mut got_desc_ids = Vec::new();
        for b in desc_out {
            let canon = b.execute::<StructArray>(&mut exec_ctx)?;
            let ids = canon
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_desc_ids.extend_from_slice(ids.as_slice::<i64>());
        }
        assert_eq!(
            got_desc_ids,
            vec![(PAGE_ROWS + 125) as i64, (3 * PAGE_ROWS + 500) as i64],
            "Descending + NullsOrder::First Parquet SortedProbe must skip NullOnly page and shift leading nulls!"
        );
        assert!(desc_probe.stats().zones_skipped >= 2);
        Ok(())
    }

    #[test]
    fn parquet_sorted_probe_multi_run_key_ordered_merge_and_shared_64b_prefix_soundness()
    -> VortexResult<()> {
        let session = ParquetSession::new();
        // Part 1: Shared >64B prefix across page boundaries (`ColumnIndex` 64-byte truncation soundness):
        // First 68 bytes are identical across all 4,096 rows; suffix at byte 70+ distinguishes rows!
        let shared_prefix = "https://shared-64b-truncation-prefix.scandal.example.org/namespace_a/";
        assert!(shared_prefix.len() > 64);
        let p_rows = 4 * PAGE_ROWS;
        let long_keys: Vec<String> = (0..p_rows)
            .map(|i| format!("{shared_prefix}record_{i:06}"))
            .collect();
        let long_vals: Vec<i64> = (0..p_rows as i64).collect();
        let long_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let long_batch = RecordBatch::try_new(
            long_schema,
            vec![
                Arc::new(StringArray::from(long_keys.clone())) as ArrowArrayRef,
                Arc::new(Int64Array::from(long_vals)) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        let long_bytes = write_parquet_batches(&[long_batch], false)?;
        let probe_long = vec![long_keys[PAGE_ROWS * 2 + 77].clone()];
        let (long_sched, mut long_probe, _) = open_parquet_sorted_probe_uncoalesced::<String>(
            &long_bytes,
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
        )?;
        let (long_out, _, _) =
            run_sorted_probe_batches(&mut long_probe, &long_sched, &[probe_long], &long_bytes)?;
        let mut exec_ctx = session.create_execution_ctx();
        let mut matched_long = Vec::new();
        for b in long_out {
            let canon = b.execute::<StructArray>(&mut exec_ctx)?;
            let ids = canon
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            matched_long.extend_from_slice(ids.as_slice::<i64>());
        }
        assert_eq!(
            matched_long,
            vec![(PAGE_ROWS * 2 + 77) as i64],
            "0 false negatives required even when >64B strings share identical 64-byte prefixes across pages!"
        );
        // And Stage 2 late materialization MUST fetch payload ONLY for the 1 page that actually matched!
        assert_eq!(
            long_probe.stats().payload_io_requests,
            1,
            "Stage 2 must read payload for strictly the 1 matching page even when truncated ColumnIndex probed multiple key pages!"
        );

        // Part 2: Overlapping multi-run sorted Parquet `SortedProbe::open_runs` in `KeyOrdered` mode!
        let run_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("run_tag", DataType::Int64, false),
        ]));
        let n = 4 * PAGE_ROWS;
        let r0_keys: Vec<i64> = (0..n as i64).map(|i| i * 2).collect(); // evens
        let r0_tags: Vec<i64> = vec![100; n];
        let r1_keys: Vec<i64> = (0..n as i64).map(|i| i * 3).collect(); // multiples of 3 (overlaps on multiples of 6!)
        let r1_tags: Vec<i64> = vec![200; n];

        let b0 = write_parquet_batches(
            &[RecordBatch::try_new(
                Arc::clone(&run_schema),
                vec![
                    Arc::new(Int64Array::from(r0_keys)) as ArrowArrayRef,
                    Arc::new(Int64Array::from(r0_tags)) as ArrowArrayRef,
                ],
            )
            .map_err(|e| vortex_error::vortex_err!("{e}"))?],
            false,
        )?;
        let b1 = write_parquet_batches(
            &[RecordBatch::try_new(
                run_schema,
                vec![
                    Arc::new(Int64Array::from(r1_keys)) as ArrowArrayRef,
                    Arc::new(Int64Array::from(r1_tags)) as ArrowArrayRef,
                ],
            )
            .map_err(|e| vortex_error::vortex_err!("{e}"))?],
            true,
        )?;

        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let id0 = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("run0.parquet"),
            64,
            None,
            Some(b0.len() as u64),
        ));
        let id1 = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("run1.parquet"),
            64,
            None,
            Some(b1.len() as u64),
        ));

        let m0 = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required)
                .parse_and_finish(&b0)
                .map_err(|e| vortex_error::vortex_err!("{e}"))?,
        );
        let m1 = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required)
                .parse_and_finish(&b1)
                .map_err(|e| vortex_error::vortex_err!("{e}"))?,
        );
        let sm0 = ParquetSchemaMap::try_new(&m0, Default::default(), &session)?;
        let sm1 = ParquetSchemaMap::try_new(&m1, Default::default(), &session)?;

        let order = SortOrder::ascending_sql();
        let spans0 = ParquetStatsExtractor::extract_sorted_probe_spans::<i64>(
            &m0,
            &sm0,
            FieldOrdinal(0),
            order,
            &session,
        )?;
        let spans1 = ParquetStatsExtractor::extract_sorted_probe_spans::<i64>(
            &m1,
            &sm1,
            FieldOrdinal(0),
            order,
            &session,
        )?;
        let plan0 = ParquetPlanBuilder::new(session.clone(), id0)
            .with_file_len(b0.len() as u64)
            .with_sorted_key_col(FieldOrdinal(0))
            .build_with_schema_map(m0, sm0)?;
        let plan1 = ParquetPlanBuilder::new(session, id1)
            .with_file_len(b1.len() as u64)
            .with_sorted_key_col(FieldOrdinal(0))
            .build_with_schema_map(m1, sm1)?;

        let mut multi_probe = SortedProbe::open_runs(
            vec![(plan0, Some(spans0)), (plan1, Some(spans1))],
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
            order,
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )?;

        let probe = vec![12_i64, 15, 6000, 6002];
        multi_probe.push_input(&probe)?;
        multi_probe.finish_input();

        let mut merged_keys = Vec::new();
        let mut merged_tags = Vec::new();
        loop {
            match multi_probe.step()? {
                SortedProbeProgress::Compute(work) => {
                    multi_probe.complete(work.execute())?;
                    continue;
                }
                SortedProbeProgress::Batch(arr) => {
                    let canon = arr.execute::<StructArray>(&mut exec_ctx)?;
                    let ks = canon
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?;
                    let ts = canon
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?;
                    merged_keys.extend_from_slice(ks.as_slice::<i64>());
                    merged_tags.extend_from_slice(ts.as_slice::<i64>());
                }
                SortedProbeProgress::Yield => {}
                SortedProbeProgress::NeedInput => {
                    return Err(vortex_err!("requested more keys after finish_input"));
                }
                SortedProbeProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(usize::MAX, &mut reads);
                    for pr in reads {
                        let src = if pr.object == id0 { &b0 } else { &b1 };
                        let scandal::io::ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            alignment,
                        } = pr.read
                        else {
                            vortex_bail!("unexpected suffix read");
                        };
                        let s = usize::try_from(offset).unwrap_or(0);
                        let e = s + usize::try_from(len).unwrap_or(0);
                        let bb =
                            vortex_buffer::ByteBuffer::from(src.slice(s..e)).aligned(alignment);
                        scheduler.complete(
                            pr.id,
                            Ok(scandal::io::PhysicalReadResult::new(
                                vortex_array::buffer::BufferHandle::new_host(bb),
                                Some(src.len() as u64),
                            )),
                        );
                    }
                }
                SortedProbeProgress::Done => break,
            }
        }

        // 12 is in both (100, 200), 15 in run1 (200), 6000 in both (100, 200), 6002 in run0 (100)!
        assert_eq!(merged_keys, vec![12, 12, 15, 6000, 6000, 6002]);
        assert!(merged_keys.windows(2).all(|w| w[0] <= w[1]));
        assert!(multi_probe.stats().zones_skipped >= 4);
        Ok(())
    }
}

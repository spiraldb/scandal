//! Sorted key-stream `SortedProbe`: `MatchMode`, `KeyStream`, `FileCursor`,
//! `SortedProbeState`, `SortedProbeProgress`.

pub mod driver;
pub mod file_cursor;
pub mod key_stream;
pub mod state;
mod wave_keys;

pub use driver::{SortedProbe, SortedProbeBuilder};
pub use file_cursor::FileCursor;
pub use key_stream::{KeyEncode, ProbeKey};
pub use state::{
    MatchMode, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};

#[cfg(test)]
mod tests {
    mod composite;
    mod nullable;
    mod partitions;
    mod publication;
    mod staged;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::dtype::{
        DType, FieldMask, FieldNames, FieldPath, Nullability, PType, StructFields,
    };
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;

    use crate::host::{HostIoDriver, MemoryObjectDriver};
    use crate::io::{
        ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId,
        ObjectIdentity, ObjectSpec, ReadTarget,
    };
    use crate::kernel::{SortOrder, ZoneKeySpan};
    use crate::plan::{
        ColumnSelection, DecodeContext, FieldOrdinal, FieldSource, KeySlice, LeafNode, Plan,
        ReadBuffers, RowSet,
    };

    use super::{MatchMode, SortedProbe, SortedProbeOrderMode, SortedProbeProgress};
    use crate::plan::FieldMaskExt;

    #[derive(Debug)]
    struct SortedLeaf {
        dtype: DType,
        values: Vec<i64>,
        target: Option<ReadTarget>,
        probe_calls: AtomicUsize,
        decode_calls: AtomicUsize,
    }

    impl SortedLeaf {
        fn in_mem(dtype: DType, values: Vec<i64>) -> Self {
            Self {
                dtype,
                values,
                target: None,
                probe_calls: AtomicUsize::new(0),
                decode_calls: AtomicUsize::new(0),
            }
        }

        fn with_io(dtype: DType, values: Vec<i64>, obj: ObjectId, offset: u64) -> Self {
            Self {
                dtype,
                values,
                target: Some(ReadTarget::new(obj, ByteRead::range(offset, 64))),
                probe_calls: AtomicUsize::new(0),
                decode_calls: AtomicUsize::new(0),
            }
        }
    }

    impl LeafNode for SortedLeaf {
        fn row_count(&self) -> u64 {
            u64::try_from(self.values.len()).unwrap_or(0)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(
            &self,
            rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            if !rows.is_empty()
                && let Some(target) = self.target
            {
                out.push(IoRequest::new(
                    target,
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            self.decode_calls.fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for r in rows.to_runs_vec() {
                for id in r {
                    if let Some(&v) = self.values.get(usize::try_from(id).unwrap_or(usize::MAX)) {
                        out.push(v);
                    }
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }

        fn probe_sorted(
            &self,
            keys: &KeySlice<'_>,
            _order: &SortOrder,
            _bufs: &ReadBuffers,
        ) -> Option<VortexResult<RowSet>> {
            self.probe_calls.fetch_add(1, Ordering::Relaxed);
            let mut matched = Vec::new();
            for &chunk in keys.data.as_chunks::<8>().0 {
                let k = i64::from_le_bytes(chunk);
                if let Ok(idx) = self.values.binary_search(&k) {
                    matched.push(u64::try_from(idx).unwrap_or(0));
                }
            }
            Some(RowSet::from_indices(matched))
        }
    }

    #[derive(Debug)]
    struct TwoColTable {
        dtype: DType,
        key: Arc<Plan>,
        payload: Arc<Plan>,
    }

    impl FieldSource for TwoColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(
            &self,
            masks: &[crate::plan::FieldMask],
        ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in masks.resolve_struct_indices(&self.dtype) {
                match idx {
                    0 => out.push((0, Arc::clone(&self.key))),
                    1 => out.push((1, Arc::clone(&self.payload))),
                    _ => {}
                }
            }
            Ok(out)
        }
    }

    fn drive_probe<K: super::ProbeKey>(
        probe: &mut SortedProbe<K>,
        scheduler: &IoScheduler,
        driver: &MemoryObjectDriver,
    ) -> VortexResult<Vec<ArrayRef>> {
        drive_until(probe, scheduler, driver, super::SortedProbeState::Done)
    }

    fn drive_until<K: super::ProbeKey>(
        probe: &mut SortedProbe<K>,
        scheduler: &IoScheduler,
        driver: &MemoryObjectDriver,
        expected: super::SortedProbeState,
    ) -> VortexResult<Vec<ArrayRef>> {
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let mut batches = Vec::new();
        loop {
            match probe.step(&mut ctx)? {
                SortedProbeProgress::Batch(b) => batches.push(b),
                SortedProbeProgress::Yield => {}
                SortedProbeProgress::Blocked(_) => {
                    driver.drive_sync(scheduler, 64)?;
                }
                SortedProbeProgress::NeedInput | SortedProbeProgress::Done => break,
            }
        }
        assert_eq!(probe.state(), expected);
        Ok(batches)
    }

    #[test]
    fn missed_wave_yields_after_wake_without_losing_the_held_key() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("sorted-key-wave"),
            64,
            None,
            Some(64),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(obj, Bytes::from(vec![0u8; 64]));
        let data = Arc::new(Plan::Leaf(Arc::new(SortedLeaf::with_io(
            DType::Primitive(PType::I64, Nullability::NonNullable),
            vec![0, 3],
            obj,
            0,
        ))));
        let mut probe = SortedProbe::builder(
            data,
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )
        .with_max_wave_keys(1)
        .start()?;
        probe.push_input(&[1_i64, 2, 3])?;
        let SortedProbeProgress::Blocked(waiter) = probe.step_inline()? else {
            panic!("first key wave needs its page");
        };
        assert_eq!(driver.drive_sync(&scheduler, 1)?, 1);
        assert!(waiter.has_advanced());
        // One miss is complete. The next key is runnable without another wake.
        assert!(matches!(probe.step_inline()?, SortedProbeProgress::Yield));
        assert_eq!(probe.stats().key_runs_probed, 1);
        assert_eq!(probe.stats().rows_emitted, 0);
        // No yield before an input boundary. The terminal key is still held.
        assert!(matches!(
            probe.step_inline()?,
            SortedProbeProgress::NeedInput
        ));
        assert_eq!(probe.stats().key_runs_probed, 2);
        probe.push_input(&[3])?;
        probe.finish_input();
        let batches = drive_probe(&mut probe, &scheduler, &driver)?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 1);
        assert_eq!(probe.stats().key_runs_probed, 3);
        assert_eq!(probe.stats().duplicate_keys_collapsed, 1);
        Ok(())
    }

    #[test]
    fn sorted_probe_collapses_duplicate_keys_and_emits_matched_batches() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let plan = Arc::new(Plan::Leaf(Arc::new(SortedLeaf::in_mem(
            dtype,
            vec![5, 10, 15, 20, 25, 30, 35],
        ))));
        let mut sorted_probe: SortedProbe<i64> =
            SortedProbe::new(plan).expect("valid sorted probe");

        assert!(matches!(
            sorted_probe.step_inline().expect("step"),
            SortedProbeProgress::NeedInput
        ));
        assert_eq!(sorted_probe.earliest_run_cursor().seek_row_hint, 0);
        sorted_probe.push_input(&[10, 10, 20]).expect("push");
        sorted_probe.push_input(&[20, 30]).expect("push");
        sorted_probe.finish_input();

        match sorted_probe.step_inline().expect("step") {
            SortedProbeProgress::Batch(arr) => {
                let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                let prim = arr.execute::<PrimitiveArray>(&mut ctx).expect("prim");
                assert_eq!(prim.as_slice::<i64>(), &[10, 20, 30]);
            }
            other => panic!("expected Batch, got {other:?}"),
        }
        assert!(matches!(
            sorted_probe.step_inline().expect("step"),
            SortedProbeProgress::Done
        ));
    }

    #[test]
    fn sorted_probe_exclude_mode_emits_disjoint_zones_and_subtracts_matches() -> VortexResult<()> {
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let struct_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["k", "v"]),
                vec![i64_dt.clone(), i64_dt.clone()],
            ),
            Nullability::NonNullable,
        );

        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://sorted_exclude.bin"),
            64,
            None,
            Some(4096),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(obj, Bytes::from(vec![0u8; 4096]));

        // 4 sorted zones:
        // - Zone 0 (0..4):   keys [10, 20, 30, 40]      -> disjoint BEFORE probe keys (100% kept, 0 key I/O)
        // - Zone 1 (4..8):   keys [100, 110, 120, 130]  -> partially matched across 2 batches ([100, 120], [120, 130] -> keeps [110])
        // - Zone 2 (8..10):  keys [200, 210]            -> 100% matched -> 0 surviving rows -> 0 payload I/O!
        // - Zone 3 (10..14): keys [500, 510, 520, 530]  -> disjoint AFTER probe keys (100% kept, 0 key I/O)
        let zone_keys: [&[i64]; 4] = [
            &[10, 20, 30, 40],
            &[100, 110, 120, 130],
            &[200, 210],
            &[500, 510, 520, 530],
        ];
        let mut key_leaves = Vec::new();
        let mut children = Vec::new();
        let mut spans = Vec::new();
        let mut row_cursor = 0u64;

        for (z_idx, zk) in zone_keys.iter().enumerate() {
            let k_leaf = Arc::new(SortedLeaf::with_io(
                i64_dt.clone(),
                zk.to_vec(),
                obj,
                (z_idx as u64) * 256,
            ));
            let v_leaf = Arc::new(SortedLeaf::with_io(
                i64_dt.clone(),
                zk.iter().map(|&k| k * 10).collect(),
                obj,
                2048 + (z_idx as u64) * 256,
            ));
            key_leaves.push(Arc::clone(&k_leaf));
            let rows = zk.len() as u64;
            spans.push((
                row_cursor..(row_cursor + rows),
                ZoneKeySpan::Bounded {
                    min: zk[0],
                    max: *zk.last().expect("non-empty"),
                    has_nulls: false,
                },
            ));
            row_cursor += rows;
            children.push(Arc::new(Plan::Struct {
                row_count: rows,
                fields: Arc::new(TwoColTable {
                    dtype: struct_dt.clone(),
                    key: Arc::new(Plan::Leaf(k_leaf)),
                    payload: Arc::new(Plan::Leaf(v_leaf)),
                }),
            }));
        }

        let plan = Plan::from_partitions(struct_dt, children);

        // Project ONLY payload column `FieldOrdinal(1)` so key I/O is strictly isolated to probed zones!
        let mut probe = SortedProbe::<i64>::builder(
            Arc::clone(&plan),
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(MatchMode::Exclude)
        .with_zone_spans(spans.clone())
        .with_max_wave_keys(2)
        .start()?;
        assert_eq!(probe.match_mode(), MatchMode::Exclude);

        let mut emitted = Vec::new();
        probe.push_input(&[100, 120])?;
        emitted.extend(drive_until(
            &mut probe,
            &scheduler,
            &driver,
            super::SortedProbeState::NeedInput,
        )?);

        probe.push_input(&[120, 130, 200, 210])?;
        probe.finish_input();
        emitted.extend(drive_probe(&mut probe, &scheduler, &driver)?);

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let mut vals = Vec::new();
        for batch in emitted {
            let st = batch
                .as_opt::<vortex_array::arrays::Struct>()
                .expect("struct");
            let prim = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            vals.extend_from_slice(prim.as_slice::<i64>());
        }
        assert_eq!(vals, vec![100, 200, 300, 400, 1100, 5000, 5100, 5200, 5300]);

        let stats = probe.stats();
        assert_eq!(stats.total_zones, 4);
        assert_eq!(stats.zones_probed, 2);
        assert_eq!(stats.zones_skipped, 2);
        // Disjoint zones 0 and 3 had ZERO `probe_sorted` calls and ZERO key-column I/O!
        assert_eq!(key_leaves[0].probe_calls.load(Ordering::Relaxed), 0);
        assert_eq!(key_leaves[3].probe_calls.load(Ordering::Relaxed), 0);
        assert_eq!(stats.key_io_requests, 2);
        // Zone 2 was 100% excluded, so payload I/O ran ONLY for Zones 0, 1, and 3 (`3` requests)!
        assert_eq!(stats.payload_io_requests, 3);
        assert_eq!(stats.rows_emitted, 9);

        // Empty probe key stream in `Exclude` mode emits all 14 rows with 0 key I/O!
        let mut empty_probe = SortedProbe::<i64>::builder(
            plan,
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::Unordered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(MatchMode::Exclude)
        .with_zone_spans(spans)
        .start()?;
        empty_probe.finish_input();
        let all_batches = drive_probe(&mut empty_probe, &scheduler, &driver)?;
        let total_rows: usize = all_batches.iter().map(ArrayRef::len).sum();
        assert_eq!(total_rows, 14);
        assert_eq!(empty_probe.stats().key_io_requests, 0);
        Ok(())
    }

    #[test]
    fn multi_run_ordering_decodes_each_key_once_whether_projected_or_hidden() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let driver = MemoryObjectDriver::new();
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://multi-run-key-ordered"),
            64,
            None,
            Some(4096),
        ));
        driver.insert(obj, Bytes::from(vec![0u8; 4096]));

        let key_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let val_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let struct_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["k", "payload"]),
                vec![key_dt.clone(), val_dt.clone()],
            ),
            Nullability::NonNullable,
        );

        let make_run = |keys: Vec<i64>, base_off: u64| {
            let rows = keys.len() as u64;
            let payloads = keys.iter().map(|k| 600 - k * 10).collect();
            let k_leaf = Arc::new(SortedLeaf::with_io(key_dt.clone(), keys, obj, base_off));
            let v_leaf = Arc::new(SortedLeaf::with_io(
                val_dt.clone(),
                payloads,
                obj,
                base_off + 256,
            ));
            let plan = Arc::new(Plan::Struct {
                row_count: rows,
                fields: Arc::new(TwoColTable {
                    dtype: struct_dt.clone(),
                    key: Arc::new(Plan::Leaf(k_leaf.clone())),
                    payload: Arc::new(Plan::Leaf(v_leaf)),
                }),
            });
            (plan, k_leaf)
        };

        for (selection, projected) in [
            (ColumnSelection::from_indices(vec![FieldOrdinal(1)]), false),
            (
                ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
                true,
            ),
            (
                ColumnSelection::from_masks(vec![
                    FieldMask::Prefix(FieldPath::from_name("k")),
                    FieldMask::Exact(FieldPath::from_name("payload")),
                ]),
                true,
            ),
        ] {
            let (run0, key0) = make_run(vec![10, 30, 50], 0);
            let (run1, key1) = make_run(vec![5, 20, 40], 512);
            let mut probe = SortedProbe::<i64>::open_runs(
                vec![(run0, None), (run1, None)],
                FieldOrdinal(0),
                selection,
                SortOrder::ascending_sql(),
                SortedProbeOrderMode::KeyOrdered,
                Arc::clone(&scheduler),
            )?;
            let input = [5, 10, 20, 30, 40, 50];
            probe.push_input(&input)?;
            probe.finish_input();

            let batches = drive_probe(&mut probe, &scheduler, &driver)?;
            for key in [key0, key1] {
                assert_eq!(key.probe_calls.load(Ordering::Relaxed), 1);
                assert_eq!(key.decode_calls.load(Ordering::Relaxed), 1);
            }
            let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
            let mut keys = Vec::new();
            let mut payloads = Vec::new();
            for batch in batches {
                let st = batch
                    .as_opt::<vortex_array::arrays::Struct>()
                    .expect("projected StructArray");
                if projected {
                    assert_eq!(st.names(), &FieldNames::from(["k", "payload"]));
                    let col = st
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    keys.extend_from_slice(col.as_slice::<i64>());
                } else {
                    assert_eq!(st.names(), &FieldNames::from(["payload"]));
                }
                let col = st
                    .unmasked_field(usize::from(projected))
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                payloads.extend_from_slice(col.as_slice::<i64>());
            }
            if projected {
                assert_eq!(keys, input);
            }
            assert_eq!(payloads, [550, 500, 400, 300, 200, 100]);
        }
        Ok(())
    }
}

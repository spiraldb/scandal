//! Random / streaming point-lookup `RandomProbe`, `RandomProbeWave`, `RandomProbeBatch`.

pub mod batch;
pub mod driver;

pub use batch::{
    CompositeKey, RandomProbeBatch, RandomProbeProgress, RandomProbeState, RandomProbeStats,
    RandomProbeWave, RowAddress,
};
pub use driver::{KeySchema, RandomProbe, RandomProbeBuilder};

#[cfg(test)]
mod tests {
    mod bindings;
    mod projection;
    mod selection;
    mod sparse;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Wake, Waker};

    use futures::future::BoxFuture;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
    use vortex_buffer::ByteBuffer;
    use vortex_error::{VortexResult, vortex_bail};

    use crate::io::{
        ByteRead, IoLimits, IoRequest, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
        ReadTarget,
    };
    use crate::plan::{
        ColumnSelection, DecodeContext, DeleteSource, FieldMask, FieldOrdinal, FieldSource,
        IoContext, LeafNode, Plan, ReadBuffers, RowSet, ZoneBounds, ZoneSource,
    };

    use crate::probe::ProbeCache;

    use super::{KeySchema, RandomProbe, RandomProbeProgress, RandomProbeWave, RowAddress};

    #[derive(Debug)]
    struct MemLeaf {
        dtype: DType,
        values: Vec<i64>,
    }

    impl LeafNode for MemLeaf {
        fn row_count(&self) -> u64 {
            self.values.len() as u64
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(
            &self,
            _rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            _out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let mut out = Vec::new();
            for r in rows.to_runs_vec() {
                for id in r {
                    if let Some(&v) = self.values.get(id as usize) {
                        out.push(v);
                    }
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }
    }

    #[test]
    fn row_id_probe_scatters_unsorted_requests_and_marks_missing() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let plan = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype,
            values: vec![100, 200, 300, 400, 500],
        })));
        let mut probe: RandomProbe = RandomProbe::new(plan).expect("valid random probe");

        // Request [row 4, missing row 99, row 1, duplicate row 4, row 0]
        probe
            .push_input(RandomProbeWave::from_row_ids(vec![
                RowAddress::file(0, 4),
                RowAddress::file(0, 99),
                RowAddress::file(0, 1),
                RowAddress::file(0, 4),
                RowAddress::file(0, 0),
            ]))
            .expect("push_input");
        probe.finish_input();

        let RandomProbeProgress::Batch(res) = probe.step_inline().expect("step") else {
            panic!("expected Batch");
        };
        assert_eq!(res.wave_len, 5);
        assert_eq!(res.request_indices, vec![0, 2, 3, 4]);
        assert!(res.found.value(0));
        assert!(!res.found.value(1));
        assert!(res.found.value(2));
        assert!(res.found.value(3));
        assert!(res.found.value(4));

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let prim = res.batch.execute::<PrimitiveArray>(&mut ctx).expect("prim");
        assert_eq!(prim.as_slice::<i64>(), &[500, 200, 500, 100]);
        assert!(matches!(
            probe.step_inline().expect("done"),
            RandomProbeProgress::Done
        ));
    }

    #[derive(Debug)]
    struct InitialMaskOnlyDelete {
        deleted: RowSet,
        fetch_calls: Arc<AtomicUsize>,
    }

    impl DeleteSource for InitialMaskOnlyDelete {
        fn preloaded(&self) -> crate::PreloadedDeletes<'_> {
            crate::PreloadedDeletes::Excluded(&self.deleted)
        }

        fn fetch_deleted(
            &self,
            _surviving: &RowSet,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<RowSet>> {
            self.fetch_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                vortex_bail!("initial_mask DeleteSource must not call fetch_deleted")
            })
        }
    }

    #[derive(Debug)]
    struct LazyDelete {
        deleted: RowSet,
        fetch_calls: Arc<AtomicUsize>,
    }

    impl DeleteSource for LazyDelete {
        fn fetch_deleted(
            &self,
            surviving: &RowSet,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<RowSet>> {
            self.fetch_calls.fetch_add(1, Ordering::SeqCst);
            let out = surviving.intersect(&self.deleted);
            Box::pin(async move { Ok(out) })
        }
    }

    #[derive(Debug)]
    struct RemoteDelete(ReadTarget);

    impl DeleteSource for RemoteDelete {
        fn fetch_deleted<'a>(
            &'a self,
            _surviving: &'a RowSet,
            io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<RowSet>> {
            Box::pin(async move {
                io.fetch([self.0]).await?;
                Ok(RowSet::from_range(0..1))
            })
        }
    }

    #[derive(Default)]
    struct ProbeHost(AtomicBool);

    impl Wake for ProbeHost {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn last_delete_read_wakes_parked_probe_without_more_scheduler_demand() {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("deletes"),
            1,
            None,
            Some(1),
        ));
        let target = ReadTarget::new(object, ByteRead::range(0, 1));
        let plan = Arc::new(Plan::deleted(
            Arc::new(Plan::Leaf(Arc::new(MemLeaf {
                dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
                values: vec![10, 20],
            }))),
            Arc::new(RemoteDelete(target)),
        ));
        let first = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
            values: vec![5],
        })));
        let mut probe = RandomProbe::open_files_with_cache(
            vec![
                Arc::clone(&first),
                plan,
                Arc::new(Plan::deleted(
                    first,
                    Arc::new(crate::split::ResolvedDeleteSource::new(RowSet::from_range(
                        0..1,
                    ))),
                )),
            ],
            ColumnSelection::all(),
            None,
            Arc::clone(&scheduler),
            ProbeCache::for_scheduler(&scheduler),
        )
        .expect("valid random probe");
        probe
            .push_input(RandomProbeWave::from_row_ids(vec![
                RowAddress::global(2),
                RowAddress::file(1, 0), // Deleted, as is its global alias below.
                RowAddress::global(0),
                RowAddress::global(1),
                RowAddress::file(1, 1),
                RowAddress::global(3), // Only checked after the remote delete resumes.
            ]))
            .expect("push wave");
        probe.finish_input();

        let RandomProbeProgress::Blocked(waiter) = probe.step_inline().expect("start delete read")
        else {
            panic!("expected pending delete read");
        };
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(2, &mut reads), 1);
        let host = Arc::new(ProbeHost::default());
        let _subscription = waiter
            .register_scoped(Waker::from(Arc::clone(&host)))
            .expect("park");
        let buffer = BufferHandle::new_host(ByteBuffer::full(1, 1));
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
        assert!(host.0.load(Ordering::Acquire));
        assert!(waiter.has_advanced());

        let RandomProbeProgress::Batch(batch) = probe.step_inline().expect("resume probe") else {
            panic!("expected batch");
        };
        assert_eq!(batch.request_indices, [0, 2, 4]);
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let values = batch
            .batch
            .execute::<PrimitiveArray>(&mut ctx)
            .expect("values");
        assert_eq!(values.as_slice::<i64>(), &[20, 5, 20]);
    }

    #[derive(Debug)]
    struct SingleColTable {
        dtype: DType,
        leaf: Arc<Plan>,
    }

    impl FieldSource for SingleColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            if masks.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![(0, Arc::clone(&self.leaf))])
            }
        }
    }

    #[derive(Debug)]
    struct ProbeZones(ZoneBounds);

    impl ZoneSource for ProbeZones {
        fn zone_bounds(&self) -> ZoneBounds {
            self.0.clone()
        }
    }

    #[test]
    fn key_probe_uses_chunk_local_zones_under_gapped_parent() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let schema = DType::Struct(
            vortex_array::dtype::StructFields::new(FieldNames::from(["k"]), vec![dtype.clone()]),
            Nullability::NonNullable,
        );
        let chunks = [vec![10, 20], vec![30, 40]]
            .into_iter()
            .map(|values| {
                let leaf = Arc::new(Plan::zoned(
                    Arc::new(Plan::Leaf(Arc::new(MemLeaf {
                        dtype: dtype.clone(),
                        values,
                    }))),
                    Arc::new(ProbeZones(ZoneBounds::Fixed {
                        rows_per_zone: 1,
                        row_count: 2,
                    })),
                ));
                Arc::new(Plan::Struct {
                    fields: Arc::new(SingleColTable {
                        dtype: schema.clone(),
                        leaf,
                    }),
                    row_count: 2,
                })
            })
            .collect::<Vec<_>>();
        let plan = Arc::new(Plan::zoned(
            Plan::from_partitions(schema, chunks),
            Arc::new(ProbeZones(ZoneBounds::Ragged(Arc::from([0..2, 3..4])))),
        ));
        let mut probe = RandomProbe::builder_default(plan)
            .with_key_schema(KeySchema::single(FieldOrdinal(0)))
            .start()
            .expect("valid random probe");
        // Discover the second chunk first. A key wave must fill the gap
        // without displacing that chunk's local evidence.
        probe
            .push_input(RandomProbeWave::from_row_ids(vec![RowAddress::global(3)]))
            .expect("push point");
        assert!(matches!(
            probe.step_inline().expect("point"),
            RandomProbeProgress::Batch(_)
        ));
        probe
            .push_input(RandomProbeWave::from_scalar_keys([30_i64, 10_i64]))
            .expect("push");
        probe.finish_input();
        let RandomProbeProgress::Batch(batch) = probe.step_inline().expect("step") else {
            panic!("expected Batch");
        };
        assert_eq!(batch.request_indices, vec![0, 1]);
    }

    #[test]
    fn initial_mask_deletes_exclude_deleted_rows_and_compose_with_lazy_deletes() {
        let prim_dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        // Two 4-row chunks (`0..4` -> [10, 20, 30, 40], `4..8` -> [50, 60, 70, 80]).
        let c0 = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype: prim_dtype.clone(),
            values: vec![10, 20, 30, 40],
        })));
        let c1 = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype: prim_dtype.clone(),
            values: vec![50, 60, 70, 80],
        })));
        let concat = Plan::from_partitions(prim_dtype.clone(), vec![c0, c1]);

        // 1. Pure `initial_mask() -> Some(deleted_rows)`: delete row 1 (`20`) and row 6 (`70`).
        let init_calls = Arc::new(AtomicUsize::new(0));
        let deleted_plan = Arc::new(Plan::deleted(
            Arc::clone(&concat),
            Arc::new(InitialMaskOnlyDelete {
                deleted: RowSet::from_indices(vec![1, 6]).unwrap(),
                fetch_calls: Arc::clone(&init_calls),
            }),
        ));

        let mut probe: RandomProbe = RandomProbe::new(deleted_plan).expect("valid random probe");
        probe
            .push_input(RandomProbeWave::from_row_ids(vec![
                RowAddress::file(0, 0), // live -> 10
                RowAddress::file(0, 1), // deleted via initial_mask -> excluded!
                RowAddress::file(0, 2), // live -> 30
                RowAddress::file(0, 5), // live (chunk 1) -> 60
                RowAddress::file(0, 6), // deleted via initial_mask (chunk 1) -> excluded!
                RowAddress::file(0, 7), // live (chunk 1) -> 80
            ]))
            .expect("push_input");
        probe.finish_input();

        let RandomProbeProgress::Batch(res) = probe.step_inline().expect("step") else {
            panic!("expected Batch");
        };
        assert_eq!(init_calls.load(Ordering::SeqCst), 0);
        assert_eq!(res.request_indices, vec![0, 2, 3, 5]);
        assert!(res.found.value(0));
        assert!(!res.found.value(1));
        assert!(res.found.value(2));
        assert!(res.found.value(3));
        assert!(!res.found.value(4));
        assert!(res.found.value(5));

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let vals = res.batch.execute::<PrimitiveArray>(&mut ctx).expect("prim");
        assert_eq!(vals.as_slice::<i64>(), &[10, 30, 60, 80]);

        // 2. Mixed stack (`initial_mask` + lazy `fetch_deleted`) AND key-based `RandomProbeWave`:
        let struct_leaf = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype: prim_dtype.clone(),
            values: vec![100, 200, 300, 400],
        })));
        let struct_dtype = DType::Struct(
            vortex_array::dtype::StructFields::new(FieldNames::from(["k"]), vec![prim_dtype]),
            Nullability::NonNullable,
        );
        let base_struct = Arc::new(Plan::Struct {
            fields: Arc::new(SingleColTable {
                dtype: struct_dtype,
                leaf: struct_leaf,
            }),
            row_count: 4,
        });
        let mixed_init_calls = Arc::new(AtomicUsize::new(0));
        let lazy_calls = Arc::new(AtomicUsize::new(0));
        let inner_del = Arc::new(Plan::deleted(
            base_struct,
            Arc::new(InitialMaskOnlyDelete {
                deleted: RowSet::from_indices(vec![1]).unwrap(), // deletes key 200 synchronously
                fetch_calls: Arc::clone(&mixed_init_calls),
            }),
        ));
        let outer_del = Arc::new(Plan::deleted(
            inner_del,
            Arc::new(LazyDelete {
                deleted: RowSet::from_indices(vec![2]).unwrap(), // deletes key 300 lazily
                fetch_calls: Arc::clone(&lazy_calls),
            }),
        ));

        let mut key_probe = RandomProbe::builder_default(outer_del)
            .with_key_schema(KeySchema::single(FieldOrdinal(0)))
            .start()
            .expect("valid random probe");
        key_probe
            .push_input(RandomProbeWave::from_scalar_keys([
                100_i64, 200_i64, 300_i64, 400_i64,
            ]))
            .expect("push key wave");
        key_probe.finish_input();

        let RandomProbeProgress::Batch(kres) = key_probe.step_inline().expect("key step") else {
            panic!("expected key Batch");
        };
        assert_eq!(mixed_init_calls.load(Ordering::SeqCst), 0);
        assert_eq!(lazy_calls.load(Ordering::SeqCst), 1);
        assert_eq!(kres.request_indices, vec![0, 3]);
        assert!(kres.found.value(0));
        assert!(!kres.found.value(1));
        assert!(!kres.found.value(2));
        assert!(kres.found.value(3));

        let st = kres.batch.execute::<StructArray>(&mut ctx).expect("struct");
        let kcol = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)
            .expect("kcol");
        assert_eq!(kcol.as_slice::<i64>(), &[100, 400]);
    }
}

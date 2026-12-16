use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use futures::future::BoxFuture;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler, ObjectBinding, ObjectId, ObjectSpec};
use crate::plan::{
    AggRequest, ColumnSelection, DeleteSource, FieldOrdinal, IoContext, Plan, ResidentAggregates,
    RowSet, ZoneBounds, ZoneSelection, ZoneSource,
};
use crate::probe::ProbeCache;
use crate::probe::{KeySchema, RandomProbe, RandomProbeProgress, RandomProbeWave};

use super::{MemLeaf, SingleColTable};

#[derive(Debug, Default)]
struct Routes(AtomicUsize);

impl ObjectBinding for Routes {
    fn bind(&self, scheduler: &Arc<IoScheduler>, object: &ObjectSpec) -> VortexResult<ObjectId> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(scheduler.register(object.clone()))
    }
}

#[derive(Debug)]
struct Metadata(ObjectSpec, AtomicUsize);

impl ZoneSource for Metadata {
    fn zone_bounds(&self) -> ZoneBounds {
        self.1.fetch_add(1, Ordering::Relaxed);
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 2,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        _: &'a AggRequest,
        zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            io.bind_object(&self.0)?;
            Ok(zones
                .ordinals()
                .map(|i| Some(Scalar::from([10_i64, 20_i64][i])))
                .collect())
        })
    }
}

impl DeleteSource for Metadata {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            io.bind_object(&self.0)?;
            Ok(RowSet::from_range(0..1))
        })
    }
}

fn keyed_plan(metadata: Arc<Metadata>) -> Arc<Plan> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let fields = SingleColTable {
        dtype: DType::Struct(
            StructFields::new(FieldNames::from(["k"]), vec![dtype.clone()]),
            Nullability::NonNullable,
        ),
        leaf: Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype,
            values: vec![10, 20],
        }))),
    };
    Arc::new(Plan::Deleted {
        data: Arc::new(Plan::zoned(
            Arc::new(Plan::Struct {
                fields: Arc::new(fields),
                row_count: 2,
            }),
            metadata.clone(),
        )),
        deletes: metadata,
    })
}

#[test]
fn cached_layout_binds_both_key_bounds_and_deletes_per_host() -> VortexResult<()> {
    let plan = keyed_plan(Arc::new(Metadata(
        ObjectSpec::nvme("metadata", None),
        AtomicUsize::default(),
    )));
    for _ in 0..2 {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let routes = Arc::new(Routes::default());
        let mut probe = RandomProbe::open_files_in_scope(
            vec![Arc::clone(&plan)],
            ColumnSelection::all(),
            Some(KeySchema::single(FieldOrdinal(0))),
            scheduler.scope().with_object_binding(routes.clone()),
            ProbeCache::new(&scheduler, 1024, 1024),
        );
        for _ in 0..2 {
            probe.push_input(RandomProbeWave::from_scalar_keys([10_i64, 20_i64]))?;
            let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
                panic!("expected a filtered key batch");
            };
            assert_eq!(batch.request_indices, [1]);
            // The second wave reuses the first wave's bounds and delete mask.
            assert_eq!(routes.0.load(Ordering::Relaxed), 3);
        }
    }
    Ok(())
}

/// Omitting the first zone must not shift the second zone onto the
/// first. Exercise both the direct and per-column routes to an owned job.
#[derive(Debug)]
struct ShortBounds {
    driver: thread::ThreadId,
    calls: AtomicUsize,
}

impl ZoneSource for ShortBounds {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 2,
        }
    }

    fn resident_aggregates(
        self: Arc<Self>,
        _: &[AggRequest],
        _: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        Some(Box::new(move |_| {
            assert_ne!(thread::current().id(), self.driver);
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(vec![vec![Some(Scalar::from(20_i64))]])
        }))
    }
}

#[test]
fn incomplete_bounds_cannot_prune_the_first_match() -> VortexResult<()> {
    for on_field in [false, true] {
        let bounds = Arc::new(ShortBounds {
            driver: thread::current().id(),
            calls: AtomicUsize::default(),
        });
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let mut leaf = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype: dtype.clone(),
            values: vec![10, 20],
        })));
        if on_field {
            leaf = Arc::new(Plan::zoned(leaf, bounds.clone()));
        }
        let fields = SingleColTable {
            dtype: DType::Struct(
                StructFields::new(FieldNames::from(["k"]), vec![dtype]),
                Nullability::NonNullable,
            ),
            leaf,
        };
        let mut plan = Arc::new(Plan::Struct {
            fields: Arc::new(fields),
            row_count: 2,
        });
        if !on_field {
            plan = Arc::new(Plan::zoned(plan, bounds.clone()));
        }
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let mut probe = RandomProbe::open_files_in_scope(
            vec![plan],
            ColumnSelection::all(),
            Some(KeySchema::single(FieldOrdinal(0))),
            scheduler.scope(),
            ProbeCache::new(&scheduler, 1024, 1024),
        );
        probe.push_input(RandomProbeWave::from_scalar_keys([10_i64]))?;
        let batch = loop {
            match probe.step()? {
                RandomProbeProgress::Compute(work) => {
                    let result = thread::spawn(move || work.execute())
                        .join()
                        .unwrap_or_else(|e| std::panic::resume_unwind(e));
                    probe.complete(result)?;
                }
                RandomProbeProgress::Batch(batch) => break batch,
                other => panic!("missing bound must leave the key for evaluation, got {other:?}"),
            }
        };
        assert_eq!(batch.request_indices, [0]);
        assert_eq!(bounds.calls.load(Ordering::Relaxed), 2);
    }
    Ok(())
}

#[test]
fn synchronous_prerequisites_advance_once_per_turn_without_rescanning_files() -> VortexResult<()> {
    const FILES: usize = 32;
    let metadata = Arc::new(Metadata(
        ObjectSpec::nvme("metadata", None),
        AtomicUsize::default(),
    ));
    let plan = keyed_plan(Arc::clone(&metadata));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let routes = Arc::new(Routes::default());
    let mut probe = RandomProbe::open_files_in_scope(
        vec![plan; FILES],
        ColumnSelection::all(),
        Some(KeySchema::single(FieldOrdinal(0))),
        scheduler.scope().with_object_binding(routes.clone()),
        ProbeCache::for_scheduler(&scheduler),
    );
    probe.push_input(RandomProbeWave::from_scalar_keys([10_i64, 20]))?;
    probe.finish_input();
    for _ in 0..(4 * FILES) {
        let polls = routes.0.load(Ordering::Relaxed);
        let progress = probe.step()?;
        let after = routes.0.load(Ordering::Relaxed);
        assert!(after - polls <= 1, "a turn polled unrelated format tasks");
        match progress {
            RandomProbeProgress::Compute(work) => {
                probe.complete(work.execute())?;
                assert_eq!(routes.0.load(Ordering::Relaxed), after);
            }
            RandomProbeProgress::Batch(batch) => {
                assert_eq!(batch.request_indices, vec![1; FILES]);
                assert_eq!(after, 3 * FILES);
                // Includes layout checks and pruning, but no prefix replay.
                assert!(metadata.1.load(Ordering::Relaxed) < 10 * FILES);
                return Ok(());
            }
            other => panic!("unexpected immediate progress {other:?}"),
        }
    }
    panic!("point lookup stalled");
}

#[test]
fn mismatched_cache_reports_layout_error_on_first_step() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::default());
    let other = Arc::new(IoScheduler::default());
    let mut probe = RandomProbe::open_files_with_cache(
        vec![],
        ColumnSelection::all(),
        None,
        scheduler,
        ProbeCache::for_scheduler(&other),
    );
    probe.push_input(RandomProbeWave::from_global_row_ids([0]))?;
    let error = probe.step().expect_err("cache scheduler must match");
    assert!(error.to_string().contains("another I/O scheduler"));
    assert!(
        probe
            .push_input(RandomProbeWave::from_global_row_ids([0]))
            .is_err()
    );
    Ok(())
}

#[test]
fn a_single_inherited_zone_does_not_hide_local_key_partitions() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let schema = DType::Struct(
        StructFields::new(FieldNames::from(["k"]), vec![dtype.clone()]),
        Nullability::NonNullable,
    );
    let field = Plan::zoned(
        Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype,
            values: vec![10, 20],
        }))),
        Arc::new(Metadata(
            ObjectSpec::nvme("key pages", None),
            AtomicUsize::default(),
        )),
    );
    let chunk = Arc::new(Plan::Struct {
        fields: Arc::new(SingleColTable {
            dtype: schema.clone(),
            leaf: Arc::new(field),
        }),
        row_count: 2,
    });
    // Both chunks lie inside one valid parent zone. The second chunk's
    // field positions still start at zero, including on a warm wave.
    let plan = Arc::new(Plan::zoned(
        Plan::from_partitions(schema, vec![Arc::clone(&chunk), chunk]),
        Arc::new(super::ProbeZones(ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 4,
        })),
    ));
    let scheduler = Arc::new(IoScheduler::default());
    let routes = Arc::new(Routes::default());
    let mut probe = RandomProbe::open_files_in_scope(
        vec![plan],
        ColumnSelection::all(),
        Some(KeySchema::single(FieldOrdinal(0))),
        scheduler.scope().with_object_binding(routes.clone()),
        ProbeCache::for_scheduler(&scheduler),
    );
    for key in [10_i64, 20] {
        probe.push_input(RandomProbeWave::from_scalar_keys([key]))?;
        let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
            panic!("expected a key batch");
        };
        assert_eq!(batch.request_indices, [0, 0]);
        assert_eq!(routes.0.load(Ordering::Relaxed), 4);
    }
    assert_eq!(probe.stats().zones_pruned, 4);
    Ok(())
}

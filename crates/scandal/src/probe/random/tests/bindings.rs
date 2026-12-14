use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler, ObjectBinding, ObjectId, ObjectSpec};
use crate::plan::{
    AggRequest, ColMask, DeleteSource, FieldId, IoCx, Plan, RowSet, ZoneBounds, ZoneSelection,
    ZoneSource,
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
struct Metadata(ObjectSpec);

impl ZoneSource for Metadata {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 2,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        _: &'a AggRequest,
        zones: &'a ZoneSelection,
        io: &'a mut IoCx<'_>,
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
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            io.bind_object(&self.0)?;
            Ok(RowSet::from_range(0..1))
        })
    }
}

#[test]
fn cached_layout_binds_both_key_bounds_and_deletes_per_host() -> VortexResult<()> {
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
    let metadata = Arc::new(Metadata(ObjectSpec::nvme("metadata", None)));
    let plan = Arc::new(Plan::Deleted {
        data: Arc::new(Plan::zoned(
            Arc::new(Plan::Struct {
                fields: Arc::new(fields),
                row_count: 2,
            }),
            metadata.clone(),
        )),
        deletes: metadata,
    });

    for _ in 0..2 {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let routes = Arc::new(Routes::default());
        let mut probe = RandomProbe::open_files_in_scope(
            vec![Arc::clone(&plan)],
            ColMask::all(),
            Some(KeySchema::single(FieldId(0))),
            scheduler.scope().with_object_binding(routes.clone()),
            ProbeCache::new(&scheduler, 1024, 1024),
        );
        for _ in 0..2 {
            probe.push_input(RandomProbeWave::from_scalar_keys([10_i64, 20_i64]))?;
            let RandomProbeProgress::Batch(batch) = probe.step()? else {
                panic!("expected a filtered key batch");
            };
            assert_eq!(batch.request_indices, [1]);
            // The second wave reuses the first wave's bounds and delete mask.
            assert_eq!(routes.0.load(Ordering::Relaxed), 3);
        }
    }
    Ok(())
}

/// This malformed source omitted the missing first zone. Neither extremum
/// can be attributed to a zone, so a point probe must ignore the column.
#[derive(Debug)]
struct ShortBounds;

impl ZoneSource for ShortBounds {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 2,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        _: &'a AggRequest,
        _: &'a ZoneSelection,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async { Ok(vec![Some(Scalar::from(20_i64))]) })
    }
}

#[test]
fn incomplete_bounds_cannot_prune_the_first_match() -> VortexResult<()> {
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

    let plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Struct {
            fields: Arc::new(fields),
            row_count: 2,
        }),
        Arc::new(ShortBounds),
    ));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let mut probe = RandomProbe::open_files_in_scope(
        vec![plan],
        ColMask::all(),
        Some(KeySchema::single(FieldId(0))),
        scheduler.scope(),
        ProbeCache::new(&scheduler, 1024, 1024),
    );
    probe.push_input(RandomProbeWave::from_scalar_keys([10_i64]))?;
    let RandomProbeProgress::Batch(batch) = probe.step()? else {
        panic!("a missing bound must leave the key for evaluation");
    };
    assert_eq!(batch.request_indices, [0]);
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
        Arc::new(Metadata(ObjectSpec::nvme("key pages", None))),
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
        ColMask::all(),
        Some(KeySchema::single(FieldId(0))),
        scheduler.scope().with_object_binding(routes.clone()),
        ProbeCache::for_scheduler(&scheduler),
    );
    for key in [10_i64, 20] {
        probe.push_input(RandomProbeWave::from_scalar_keys([key]))?;
        let RandomProbeProgress::Batch(batch) = probe.step()? else {
            panic!("expected a key batch");
        };
        assert_eq!(batch.request_indices, [0, 0]);
        assert_eq!(routes.0.load(Ordering::Relaxed), 4);
    }
    assert_eq!(probe.stats().zones_pruned, 4);
    Ok(())
}

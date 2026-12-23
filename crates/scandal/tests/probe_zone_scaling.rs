//! Shared zone metadata across resident chunks. Run the ignored test with
//! --nocapture. Each repetition starts a new probe and repeats the same wave.

#![cfg(feature = "probe")]
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use futures::future::BoxFuture;
use scandal::operator::probe::{KeySchema, RandomProbe, RandomProbeProgress, RandomProbeWave};
use scandal::plan::{
    AggRequest, DecodeContext, FieldOrdinal, IoContext, IoRequest, LeafNode, Plan, ReadBuffers,
    RowSet, ZoneBounds, ZoneSelection, ZoneSource,
};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

// Coprime with power-of-two chunk sizes so internal boundaries cross zones.
const WIDTH: u64 = 67;

#[derive(Debug)]
struct Zones {
    rows: u64,
    slots: AtomicUsize,
}

impl ZoneSource for Zones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: WIDTH,
            row_count: self.rows,
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        mask: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            Ok(requests
                .iter()
                .map(|request| {
                    let upper = request.func().is::<Max>();
                    assert!(upper || request.func().is::<Min>());
                    self.slots
                        .fetch_add(mask.selected_count(), Ordering::Relaxed);
                    mask.ordinals()
                        .map(|ordinal| {
                            let start = ordinal as u64 * WIDTH;
                            let key = if upper {
                                (start + WIDTH).min(self.rows) - 1
                            } else {
                                start
                            };
                            Some(Scalar::from(key as i64))
                        })
                        .collect()
                })
                .collect())
        })
    }
}

#[derive(Debug)]
struct Chunk {
    values: ArrayRef,
    decoded: Arc<AtomicUsize>,
}

impl LeafNode for Chunk {
    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn reads(&self, _: &RowSet, _: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("empty decode"))?;
        let values = self.values.filter(mask)?;
        self.decoded.fetch_add(values.len(), Ordering::Relaxed);
        Ok(values)
    }
}

struct Fixture {
    plan: Arc<Plan>,
    zones: Arc<Zones>,
    decoded: Arc<AtomicUsize>,
}

struct Sample {
    ns: u128,
    slots: usize,
    decoded: usize,
    tasks: usize,
    touched: u64,
    pruned: u64,
}

impl Fixture {
    fn new(rows: u64, chunks: u64) -> Self {
        let size = rows / chunks;
        assert_eq!(size * chunks, rows);
        let decoded = Arc::new(AtomicUsize::default());
        let parts = (0..chunks)
            .map(|i| {
                let start = (i * size) as i64;
                let values = PrimitiveArray::from_iter(start..start + size as i64).into_array();
                Arc::new(Plan::Leaf(Arc::new(Chunk {
                    values,
                    decoded: Arc::clone(&decoded),
                })))
            })
            .collect();
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let zones = Arc::new(Zones {
            rows,
            slots: AtomicUsize::default(),
        });
        let plan = Arc::new(Plan::zoned(
            Plan::from_partitions(dtype, parts),
            Arc::clone(&zones) as Arc<dyn ZoneSource>,
        ));
        Self {
            plan,
            zones,
            decoded,
        }
    }

    fn pair(&self, keys: &[i64]) -> VortexResult<[Sample; 2]> {
        let mut probe = RandomProbe::builder_default(Arc::clone(&self.plan))
            .with_key_schema(KeySchema::single(FieldOrdinal(0)))
            .start()?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let mut wave = || -> VortexResult<Sample> {
            let input = RandomProbeWave::from_scalar_keys(keys.iter().copied());
            let before = probe.stats();
            let mut tasks = 0;
            let start = Instant::now();
            probe.push_input(input)?;
            let batch = loop {
                match probe.step()? {
                    RandomProbeProgress::Compute(work) => {
                        tasks += 1;
                        probe.complete(work.execute_with(&mut ctx))?;
                    }
                    RandomProbeProgress::Batch(batch) => break batch,
                    RandomProbeProgress::Yield => continue,
                    RandomProbeProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
                    _ => vortex_bail!("expected one batch per key wave"),
                }
            };
            let ns = start.elapsed().as_nanos();
            let after = probe.stats();
            assert_eq!(batch.wave_len, keys.len());
            assert!(
                batch
                    .request_indices
                    .into_iter()
                    .eq(0..u32::try_from(keys.len())?)
            );
            let values = batch.batch.execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(values.as_slice::<i64>(), keys);
            Ok(Sample {
                ns,
                slots: self.zones.slots.swap(0, Ordering::Relaxed),
                decoded: self.decoded.swap(0, Ordering::Relaxed),
                tasks,
                touched: after.zones_touched - before.zones_touched,
                pruned: after.zones_pruned - before.zones_pruned,
            })
        };
        Ok([wave()?, wave()?])
    }
}

#[test]
fn shared_zone_bounds_only_read_overlapping_slots_once() -> VortexResult<()> {
    let fixture = Fixture::new(512, 4);
    let [cold, warm] = fixture.pair(&[511, 128, 127, 0, 67, 256, 383, 384])?;
    // Eight physical zones plus one extra intersection at each chunk boundary.
    assert_eq!(cold.slots, 2 * (8 + 3));
    assert_eq!(warm.slots, 0);
    assert_eq!(cold.touched + cold.pruned, 11);
    assert_eq!(
        (cold.decoded, cold.touched, cold.pruned),
        (warm.decoded, warm.touched, warm.pruned)
    );
    Ok(())
}

#[test]
#[ignore = "prints per-wave timing and physical work as CSV"]
fn probe_zone_scaling() -> VortexResult<()> {
    const ROWS: u64 = 65536;
    let reps = std::env::var("SCANDAL_PROBE_REPS")
        .map_or(Ok(5), |s| s.parse::<usize>())
        .map_err(|_| vortex_err!("invalid SCANDAL_PROBE_REPS"))?;
    assert!(reps > 0);
    println!("chunks,zones,pattern,rep,wave,ns,slots,decoded_rows,tasks,touched,pruned");
    for chunks in [1, 16, 128, 512] {
        let fixture = Fixture::new(ROWS, chunks);
        for (pattern, stride) in [("clustered", 1), ("spread", 1024)] {
            let keys: Vec<i64> = (0..64).map(|i| i * stride + 32).collect();
            for rep in 0..reps {
                let [cold, warm] = fixture.pair(&keys)?;
                for (wave, sample) in [("cold", cold), ("warm", warm)] {
                    println!(
                        "{chunks},{},{pattern},{rep},{wave},{},{},{},{},{},{}",
                        ROWS.div_ceil(WIDTH),
                        sample.ns,
                        sample.slots,
                        sample.decoded,
                        sample.tasks,
                        sample.touched,
                        sample.pruned,
                    );
                }
            }
        }
    }
    Ok(())
}

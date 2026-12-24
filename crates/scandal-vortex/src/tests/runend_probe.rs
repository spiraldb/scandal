//! Probe serialized RunEnd segments through the same leaf used by sorted probes.
use std::sync::Arc;
use std::time::Instant;

use scandal::io::ObjectId;
use scandal::plan::{KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SortOrder};
use vortex_array::arrays::{PrimitiveArray, RunEnd};
use vortex_array::buffer::BufferHandle;
use vortex_array::serde::SerializeOptions;
use vortex_array::{ArrayContext, ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::{Alignment, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::segments::SegmentId;
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use super::make_vortex_session;
use crate::VortexPlanBuilder;

fn flat_leaf(
    session: VortexSession,
    array: ArrayRef,
) -> VortexResult<(Arc<dyn LeafNode>, ReadBuffers)> {
    let context = ArrayContext::empty();
    let chunks = array.serialize(&context, &session, &SerializeOptions::default())?;
    let mut bytes = ByteBufferMut::with_capacity(chunks.iter().map(|b| b.len()).sum());
    for chunk in chunks {
        bytes.extend_from_slice(chunk.as_ref());
    }
    let specs = [SegmentSpec {
        offset: 0,
        length: u32::try_from(bytes.len())?,
        alignment: Alignment::none(),
    }];
    let layout = FlatLayout::new(
        array.len() as u64,
        array.dtype().clone(),
        SegmentId::from(0_u32),
        ReadContext::new(context.to_ids()),
    )
    .into_layout();
    let plan = VortexPlanBuilder::new(session, ObjectId(0))
        .with_target_morsel_rows(None)
        .build(&layout, Arc::from(specs))?;
    let Plan::Leaf(leaf) = plan.as_ref() else {
        vortex_bail!("expected a flat leaf")
    };
    let mut reads = Vec::new();
    leaf.reads(
        &RowSet::from_range(0..leaf.row_count()),
        &scandal::plan::ReadBuffers::empty(),
        &mut reads,
    )?;
    assert_eq!(reads.len(), 1);
    let buffers = ReadBuffers::from_entries(vec![(
        reads[0].target,
        BufferHandle::new_host(bytes.freeze()),
    )]);
    Ok((Arc::clone(leaf), buffers))
}

fn probe(leaf: &dyn LeafNode, buffers: &ReadBuffers, key: i64) -> VortexResult<RowSet> {
    let keys = KeySlice {
        data: &key.to_le_bytes(),
        len: 1,
    };
    leaf.probe_sorted(&keys, &SortOrder::ascending_total(), buffers)
        .ok_or_else(|| vortex_err!("expected sorted probe support"))?
}

#[test]
fn only_visible_runs_determine_the_sorted_null_prefix() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    // Only [NULL x 3, 10 x 3, 20 x 3] is sorted. The hidden suffix starts
    // with the rest of the 20 run and ends in a second null run.
    let ends = PrimitiveArray::from_iter([2_u32, 5, 8, 13, 17]);
    let values = PrimitiveArray::from_option_iter([Some(900_i64), None, Some(10), Some(20), None]);
    let array =
        RunEnd::try_new_offset_length(ends.into_array(), values.into_array(), 2, 9, &mut ctx)?;
    let (leaf, buffers) = flat_leaf(session, array.into_array())?;
    for (key, rows) in [(10, 3..6), (20, 6..9)] {
        assert_eq!(probe(leaf.as_ref(), &buffers, key)?.to_runs_vec(), [rows]);
    }
    let slice = leaf
        .slice_window(1..8)
        .ok_or_else(|| vortex_err!("missing slice"))?;
    for (key, rows) in [(10, 2..5), (20, 5..7)] {
        assert_eq!(probe(slice.as_ref(), &buffers, key)?.to_runs_vec(), [rows]);
    }
    Ok(())
}

#[test]
fn sliced_float_runs_match_both_signs_of_zero_at_native_width() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let ends = PrimitiveArray::from_iter([2_u32, 5, 9, 12]);
    let values = PrimitiveArray::from_iter([-1.0_f32, -0.0, 0.0, 1.0]);
    let array = RunEnd::try_new(ends.into_array(), values.into_array(), &mut ctx)?;
    let (leaf, buffers) = flat_leaf(session, array.into_array())?;
    let slice = leaf
        .slice_window(3..11)
        .ok_or_else(|| vortex_err!("missing slice"))?;
    let lookup = |data: &[u8]| {
        slice
            .probe_sorted(
                &KeySlice { data, len: 1 },
                &SortOrder::ascending_sql(),
                &buffers,
            )
            .ok_or_else(|| vortex_err!("expected sorted probe support"))?
    };
    let expected = 0..6;
    assert_eq!(
        lookup(&0_f32.to_le_bytes())?.to_runs_vec(),
        std::slice::from_ref(&expected)
    );
    assert!(lookup(&0_f64.to_le_bytes()).is_err());
    Ok(())
}

#[test]
#[ignore = "paired local CPU timings"]
fn runend_probe_scaling() -> VortexResult<()> {
    let reps = std::env::var("SCANDAL_RUNEND_REPS")
        .map_or(Ok(32), |s| s.parse::<usize>())
        .map_err(|_| vortex_err!("invalid SCANDAL_RUNEND_REPS"))?;
    assert!(reps > 0);
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    println!("run_rows,nullable,sliced,probes,hits,total_ns");
    for width in [1_u32, 64, 1024, 16384] {
        for nullable in [false, true] {
            let ends = PrimitiveArray::from_iter((1..=64).map(|i| i * width));
            let values = if nullable {
                PrimitiveArray::from_option_iter((0..64_i64).map(|i| (i > 0).then_some(i)))
            } else {
                PrimitiveArray::from_iter(0..64_i64)
            };
            let array = RunEnd::try_new(ends.into_array(), values.into_array(), &mut ctx)?;
            let (leaf, buffers) = flat_leaf(session.clone(), array.into_array())?;
            for sliced in [false, true] {
                let trim = if sliced {
                    u64::from(width / 2).max(1)
                } else {
                    0
                };
                let window = if sliced {
                    leaf.slice_window(trim..leaf.row_count() - trim)
                        .ok_or_else(|| vortex_err!("missing slice"))?
                } else {
                    Arc::clone(&leaf)
                };
                let expected = 32 * u64::from(width) - trim..33 * u64::from(width) - trim;
                let lookup = || probe(window.as_ref(), &buffers, 32);
                assert_eq!(lookup()?.to_runs_vec(), std::slice::from_ref(&expected));
                let mut results = Vec::with_capacity(reps);
                let start = Instant::now();
                for _ in 0..reps {
                    results.push(lookup()?);
                }
                let elapsed = start.elapsed().as_nanos();
                for rows in results {
                    assert_eq!(rows.to_runs_vec(), std::slice::from_ref(&expected));
                }
                println!("{width},{nullable},{sliced},{reps},{width},{elapsed}");
            }
        }
    }
    Ok(())
}

//! Exercise the host's side of both aggregate delivery contracts.
use std::num::NonZeroUsize;

use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::mean::Mean;

use super::*;
use crate::plan::FieldOrdinal;

#[test]
fn repeated_keys_merge_states_before_finalization() -> VortexResult<()> {
    let mut children = Vec::new();
    for (keys, values) in [([0u8, 0, 1], [2i32, 4, 10]), ([0, 1, 1], [12, 20, 30])] {
        let arr = StructArray::try_new(
            FieldNames::from(["key", "unused", "value"]),
            vec![
                PrimitiveArray::from_iter(keys).into_array(),
                PrimitiveArray::from_iter([0_i32; 3]).into_array(),
                PrimitiveArray::from_iter(values).into_array(),
            ],
            3,
            Validity::NonNullable,
        )?
        .into_array();
        children.push(Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr }))));
    }
    let dtype = children[0].dtype().clone();
    let plan = Plan::try_from_partitions(dtype.clone(), children)?;
    let opts = NumericalAggregateOpts::default();
    let measures = vec![
        AggRequest::row_count(),
        AggRequest::expr(
            get_item("value", root()).bind(&dtype)?,
            Mean::combined().bind(PairOptions(opts, opts)),
        ),
    ];
    let emit = Emit::grouped_aggregate(
        vec![get_item("key", root()).bind(&dtype)?],
        measures.clone(),
    )?;
    let request = ScanRequest::new(None, emit);
    assert_eq!(
        request.decode_columns().indices(),
        Some(&[FieldOrdinal(0), FieldOrdinal(2)][..])
    );
    let expected = request.expected_output_dtype().unwrap();
    let scan = Scan::open(plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut groups = [
        AccumulatorSet::try_new(&measures)?,
        AccumulatorSet::try_new(&measures)?,
    ];
    let mut batches = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                assert_eq!(batch.dtype(), &expected);
                batches += 1;
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                for row in 0..fields.len() {
                    let key = fields
                        .unmasked_field(0)
                        .execute_scalar(row, &mut ctx)?
                        .as_primitive()
                        .as_::<u8>()
                        .unwrap();
                    for slot in 0..measures.len() {
                        let partial = fields
                            .unmasked_field(slot + 1)
                            .execute_scalar(row, &mut ctx)?;
                        groups[usize::from(key)].merge_planned_partial(slot, &partial)?;
                    }
                }
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => panic!("unexpected wait for in-memory input"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert!(batches >= 2);
    assert!(worker.take_accumulators().is_err());
    for (mut group, mean) in groups.into_iter().zip([6., 20.]) {
        let result = group.finish()?;
        assert_eq!(result[0], Scalar::from(3_u64));
        assert_eq!(result[1].as_primitive().as_::<f64>(), Some(mean));
    }
    Ok(())
}

#[test]
fn empty_input_only_has_a_global_group() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let plan = Arc::new(Plan::Empty {
        dtype: dtype.clone(),
    });
    let measures = vec![AggRequest::row_count()];
    assert!(Emit::grouped_aggregate(vec![], measures.clone()).is_err());
    let scalar = ScanRequest::new(None, Emit::scalar_aggregate(measures.clone()));
    let scan = Scan::open(Arc::clone(&plan), scalar.clone(), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    assert_eq!(worker.finish_aggregates()?, [Scalar::from(0_u64)]);
    assert!(worker.take_accumulators().is_err());

    for requests in [measures, vec![]] {
        let grouped = ScanRequest::new(
            None,
            Emit::grouped_aggregate(vec![root().bind(&dtype)?], requests)?,
        );
        assert!(
            Scan::builder(Arc::clone(&plan), grouped.clone(), ScanOrder::Unordered)?
                .start_partials(NonZeroUsize::MIN)
                .is_err()
        );
        let scan = Scan::open(Arc::clone(&plan), grouped, ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert!(worker.finish_aggregates().is_err());
    }
    for unranked in [false, true] {
        let builder = Scan::builder(Arc::clone(&plan), scalar.clone(), ScanOrder::Unordered)?;
        let scan = if unranked {
            builder.without_ranking()
        } else {
            builder
        }
        .start_partials(NonZeroUsize::MIN)?;
        let mut worker = scan.worker();
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert!(worker.take_accumulators().is_err());
    }
    Ok(())
}

#[test]
fn keyed_partial_stream_cannot_lose_source_order() -> VortexResult<()> {
    let part = |value| {
        Arc::new(Plan::Leaf(Arc::new(InMemLeaf {
            arr: PrimitiveArray::from_iter([value]).into_array(),
        })))
    };
    let children = vec![part(7_i64), part(3_i64)];
    let dtype = children[0].dtype().clone();
    let root_plan = Plan::try_from_partitions(dtype.clone(), children)?;
    let emit = Emit::grouped_aggregate(
        vec![crate::plan::lit(1_i64).bind(&dtype)?],
        vec![AggRequest::root(dtype, First.bind(EmptyOptions))],
    )?;
    let request = ScanRequest::new(None, emit);
    // Reversing completion would produce 3 instead of 7. Reject before a
    // second worker can be issued a key with an untagged First state.
    assert!(
        matches!(Scan::open(root_plan, request, ScanOrder::Unordered),
        Err(error) if error.to_string().contains("reorderable"))
    );
    Ok(())
}

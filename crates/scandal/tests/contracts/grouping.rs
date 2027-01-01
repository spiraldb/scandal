//! Measure the states a host actually receives, including after policy feedback.
use super::*;
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::arrays::{DictArray, VarBinViewArray};

#[test]
fn scattered_keys_still_reduce_across_batches() -> vortex_error::VortexResult<()> {
    let n = 65_536;
    let ids = 0..n as i32;
    let flag = PrimitiveArray::from_iter(ids.clone().map(|i| (i % 2) as u8)).into_array();
    let labels = VarBinViewArray::from_iter_str(["one", "two", "three"]).into_array();
    let codes = PrimitiveArray::from_iter(ids.clone().map(|i| i % 3)).into_array();
    let dict = DictArray::try_new(codes, labels)?.into_array();
    let text =
        VarBinViewArray::from_iter_str(["a", "b", "c", "d", "e"].into_iter().cycle().take(n))
            .into_array();
    let runs = PrimitiveArray::from_iter(ids.clone().map(|i| (i / 4) % 3)).into_array();
    let pair = PrimitiveArray::from_iter(ids.clone().map(|i| i / 2 % 2)).into_array();
    let wide =
        PrimitiveArray::from_iter(ids.clone().map(|i| i64::from(i % 89) * 1_000_003)).into_array();
    let nullable =
        PrimitiveArray::from_option_iter(ids.clone().map(|i| (i % 7 != 0).then_some(i % 7)))
            .into_array();
    for (keys, groups) in [
        (vec![text.clone()], 5),
        (vec![flag.clone(), pair], 4),
        (
            vec![
                runs,
                PrimitiveArray::from_iter(ids.clone().map(|i| (i / 4) % 2)).into_array(),
            ],
            6,
        ),
        (vec![flag.clone(), wide], 178),
        (vec![dict.clone(), text], 15),
        (vec![flag, dict, nullable], 42),
    ] {
        let width = keys.len();
        let plan = group(keys.into_iter().map(ColumnPlan::resident).collect());
        let bound = ["a", "b", "c"]
            .into_iter()
            .take(width)
            .map(|name| col(name).bind(plan.dtype()))
            .collect::<vortex_error::VortexResult<Vec<_>>>()?;
        let mut requests = vec![vec![], vec![AggRequest::row_count()]];
        if bound[0].dtype().is_int() {
            requests.push(vec![
                AggRequest::row_count(),
                AggRequest::expr(bound[0].clone(), IntegerSum.bind(SumWidth::Wrapping)),
            ]);
        }
        for measures in requests {
            let count = !measures.is_empty();
            let query = Query {
                rows: None,
                filter: None,
                ordered: false,
                wanted: Wanted::All,
                emit: Emit::grouped_aggregate(bound.clone(), measures)?,
            };
            let out = image::scan(
                plan.clone(),
                query,
                &SESSION,
                image::Setup {
                    batch: 8192,
                    ..Default::default()
                },
                |_, _| unreachable!(),
            )?;
            if count {
                let mut ctx = ExecutionCtx::new(SESSION.clone());
                let mut total = 0;
                for b in &out.batches {
                    let states = b.array.clone().execute::<StructArray>(&mut ctx)?;
                    let counts = states
                        .unmasked_field(width)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    total += counts.as_slice::<u64>().iter().sum::<u64>();
                }
                assert_eq!(total, n as u64);
            }
            let delivered: usize = out.batches.iter().map(|b| b.array.len()).sum();
            assert!(
                delivered >= groups && delivered <= groups * out.batches.len(),
                "{groups} groups, {delivered} partials in {} batches",
                out.batches.len()
            );
        }
    }
    Ok(())
}

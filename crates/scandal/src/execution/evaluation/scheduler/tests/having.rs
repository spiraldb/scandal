use super::*;
use std::collections::BTreeMap;
use vortex_expr::{col, gt, lit};

fn counts(
    plan: &Arc<Plan>,
    workers: usize,
    cutoff: Option<u64>,
) -> (BTreeMap<Option<i64>, i64>, Vec<u64>) {
    let emit = Emit::grouped_aggregate(
        vec![col("a").bind(plan.dtype()).unwrap()],
        vec![AggRequest::row_count()],
    )
    .unwrap();
    let dtype = Query {
        emit: emit.clone(),
        wanted: Wanted::All,
        filter: None,
        rows: None,
        ordered: true,
    }
    .dtype(plan.dtype())
    .unwrap();
    let wanted = cutoff.map_or(Wanted::All, |n| {
        Wanted::Having(gt(col("a0"), lit(n)).bind(&dtype).unwrap())
    });
    let (rows, reads) = Ask {
        workers,
        plan: plan.clone(),
        rows: None,
        filter: None,
        wanted,
        emit: Some(emit),
    }
    .reads(None)
    .unwrap();
    let mut merged = BTreeMap::new();
    for row in rows {
        *merged.entry(row[0]).or_default() += row[1].unwrap();
    }
    (merged, reads)
}

#[test]
fn having_requires_every_contribution_in_the_morsel() {
    for overlap in [false, true] {
        let next = if overlap { 2 } else { 3 };
        let files = [
            table(vec![ints([1, 1, 2], &[3], 0)]),
            table(vec![ints([next, 4, 4], &[3], 100)]),
        ];
        let zones = [(1i64, 2i64), (next, 4)].map(|(lo, hi)| Zone {
            min: Some(lo.into()),
            upper: Some(InclusiveUpper(hi.into())),
            min_exact: true,
            max_exact: true,
            ..Default::default()
        });
        let stats = ZoneTable::from_zones(
            DType::Primitive(PType::I64, NonNullable),
            [Directory::STRIDE, 2 * Directory::STRIDE].into(),
            &zones,
            &mut ExecutionCtx::new(crate::session::new_scan_session()),
        )
        .unwrap();
        let plan = Arc::new(
            Directory::lazy(files[0].dtype().clone(), 2, move |i| {
                Cell::ready(files[i].clone())
            })
            .with_counts(vec![Count::new(3); 2])
            .unwrap()
            .with_field_zones(move |_| Some(Cell::ready(stats.clone()))),
        );
        for workers in [1, 4] {
            let (all, reads) = counts(&plan, workers, None);
            let (kept, actual_reads) = counts(&plan, workers, Some(1));
            assert_eq!(actual_reads, reads);
            let winners = |mut groups: BTreeMap<_, i64>| {
                groups.retain(|_, count| *count > 1);
                groups
            };
            assert_eq!(winners(kept.clone()), winners(all.clone()));
            if overlap {
                assert_eq!(kept, all);
            } else if workers == 1 {
                assert_eq!(kept, winners(all));
            }
        }
    }
}

#[test]
fn having_preserves_nulls_and_matches_final_merge() {
    let keys = (0..1024i64).map(|i| (i != 0).then_some(i % 31));
    let plan = table(vec![ColumnPlan::resident(
        PrimitiveArray::from_option_iter(keys).into_array(),
    )]);
    for workers in [1, 2, 8] {
        let (all, _) = counts(&plan, workers, None);
        for cutoff in [1, 32, 33, 34] {
            let (kept, _) = counts(&plan, workers, Some(cutoff));
            assert_eq!(kept[&None], 1);
            for (key, n) in &all {
                if *n > cutoff as i64 {
                    assert_eq!(kept.get(key), Some(n));
                } else if workers == 1 && key.is_some() {
                    assert!(!kept.contains_key(key));
                }
            }
        }
    }
}

#[test]
fn unordered_spans_each_fail_but_their_group_passes() -> VortexResult<()> {
    let n = 1 << 20;
    let plan = table(vec![ColumnPlan::resident(
        PrimitiveArray::from_iter(std::iter::repeat_n(7i64, n)).into_array(),
    )]);
    let emit = Emit::grouped_aggregate(
        vec![col("a").bind(plan.dtype())?],
        vec![AggRequest::row_count()],
    )?;
    let query = |wanted| Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted,
        emit: emit.clone(),
    };
    let dtype = query(Wanted::All).dtype(plan.dtype())?;
    let test = gt(col("a0"), lit(n as u64 - 1)).bind(&dtype)?;
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let scan = scan::Scan::open(
        plan,
        query(Wanted::Having(test)),
        Config {
            workers: 4,
            batch_rows: 1024,
            ..Config::new(session)
        },
    )?;
    let mut seats = std::array::from_fn::<_, 4, _>(|_| scan.worker());
    let mut parts = vec![];
    for turn in 0..10000 {
        match seats[turn % 4].step(|| 0)? {
            Progress::Output(batch) => {
                let count = values(&batch.array, &mut ctx)
                    .into_iter()
                    .map(|row| row[1].unwrap())
                    .sum::<i64>();
                assert!(count > 0 && count < n as i64);
                parts.push(count);
            }
            Progress::Done => {
                assert!(parts.len() > 1);
                assert_eq!(parts.iter().sum::<i64>(), n as i64);
                return Ok(());
            }
            _ => (),
        }
    }
    panic!("unordered grouped scan did not finish")
}

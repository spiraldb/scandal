use super::*;
use crate::scan::{TopN, OrderKey};
use vortex_expr::col;

#[test]
fn winners_keep_boundary_ties_and_leave_offset_to_sort() {
    for workers in 1..=8 {
        for complete in [false, true] {
            let plan = table(vec![ints([3,2,2,0,1,2], &[2,4,6], 0), ints(0..6, &[3,6], 100)]);
            let wanted = Wanted::TopN(TopN {
                keys: vec![OrderKey { expr: col("a").bind(plan.dtype()).unwrap(), descending: false, nulls_first: true }],
                limit: 2, offset: 1, complete, float_order: FloatOrder::TotalOrder,
            });
            let ask = Ask { workers, plan, wanted, rows: None, filter: None, emit: None };
            let mut got = ask.output().unwrap();
            got.sort();
            assert_eq!(got.len(), if complete { 3 } else { 5 });
            assert_eq!(got[0], [Some(0)]);
            assert_eq!(got[1], [Some(1)]);
            assert!(got[2..].iter().all(|r| r == &[Some(2)]));
        }
    }
}

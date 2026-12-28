//! Enumerate the masks a file might have, given just the facts available at bind.
use super::*;
use scandal::plan::AggRequest;
use scandal_next::plan::{Span, Step};

#[path = "../../../delete_flags.rs"]
mod delete_flags;

fn positions(bits: u8) -> RowSet {
    RowSet::from_indices((0..8).filter(|i| bits & (1 << i) != 0).collect()).unwrap()
}

fn check(seed: u64) {
    let mut state = seed;
    let mut draw = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    let mut files = vec![];
    let mut objects = vec![];
    let mut expected = vec![];
    let mut truth = 0;
    let mut minimum = 0;
    let mut maximum = 0;
    for file in 0..1 + draw(4) {
        let rows = 1 + draw(7);
        let all = (1u8 << rows) - 1;
        let mut plan = group(vec![ints(0..rows as i64)]);
        let mut deleted = 0u8;
        let mut possible = vec![0u8];
        let first = objects.len();
        let embedded = draw(4);
        for layer in 0..embedded + draw(4) {
            if layer == embedded {
                // The next mask applies to the whole file, including embedded deletes.
                plan = Arc::new(Plan::concat(plan.dtype().clone(), vec![plan]).unwrap());
            }
            let bits = match draw(6) {
                0 => 0,
                1 => all,
                2 => deleted,
                _ => draw(1 << rows) as u8,
            };
            deleted |= bits;
            let flags = if layer < embedded || draw(3) == 0 {
                for mask in &mut possible {
                    *mask |= bits;
                }
                ColumnPlan::flags(rows, Cell::ready(positions(bits)))
            } else {
                let size = (draw(2) == 0).then_some(u64::from(bits.count_ones()));
                let mut unions = vec![false; usize::from(all) + 1];
                for mask in 0..=all {
                    if size.is_none_or(|n| n == u64::from(mask.count_ones())) {
                        for prior in &possible {
                            unions[usize::from(prior | mask)] = true;
                        }
                    }
                }
                possible = (0..=all).filter(|&i| unions[usize::from(i)]).collect();
                let span = Span {
                    object: u32::try_from(objects.len()).unwrap(),
                    offset: 0,
                    len: 1,
                };
                objects.push([bits]);
                expected.push(usize::from(size != Some(0)));
                let set = Cell::read(span, |b| Ok(Step::Ready(positions(b[0]), 0)));
                delete_flags::flags(rows, set, size, &SESSION).unwrap()
            };
            plan = Arc::new(Plan::deletes(plan, Arc::new(flags)).unwrap());
        }
        let survivors = |mask: &u8| u64::from((all & !mask).count_ones());
        let actual = survivors(&deleted);
        let lo = possible.iter().map(survivors).min().unwrap();
        let hi = possible.iter().map(survivors).max().unwrap();
        if lo == hi {
            expected[first..].fill(0);
        }
        let count = plan.count(&SESSION);
        assert_eq!(
            (count.lower, count.upper, count.physical),
            (lo, hi, rows),
            "seed {seed} file {file}"
        );
        assert!((lo..=hi).contains(&actual));
        minimum += lo;
        maximum += hi;
        truth += actual;
        files.push(plan);
    }
    let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
    let count = plan.count(&SESSION);
    assert_eq!(
        (count.lower, count.upper),
        (minimum, maximum),
        "seed {seed}"
    );
    assert_eq!(count.exact(), (minimum == maximum).then_some(truth));
    let (values, reads) = image::reduce(
        plan,
        &SESSION,
        &objects,
        |i| Object {
            name: i.to_le_bytes().to_vec(),
            revision: vec![1],
        },
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(values, [Scalar::from(truth)], "seed {seed}");
    assert_eq!(reads, expected, "seed {seed}");
}

#[test]
fn generated_live_counts() {
    let first = std::env::var("SCANDAL_SEED").map_or(0, |s| s.parse().unwrap());
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    for seed in first..first + cases {
        check(seed);
    }
}

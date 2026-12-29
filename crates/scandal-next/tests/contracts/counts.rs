//! Enumerate the masks a file might have, given just the facts available at bind.
use super::*;
use scandal_next::plan::AggRequest;
use scandal_next::plan::{Count, Directory, Span, Step};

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
    let mut slots = vec![];
    let mut addresses = RowSet::empty();
    let mut objects = vec![];
    let mut expected = vec![];
    let mut truth = 0;
    let mut minimum = 0;
    let mut maximum = 0;
    for file in 0..1 + draw(4) {
        let rows = 1 + draw(7);
        let all = (1u8 << rows) - 1;
        let mut plan = group(vec![ints(0..rows as i64)]);
        // A directory mask also contains addresses outside the record prefix.
        slots.push(Count::new(rows));
        let gap = RowSet::from_range(rows..rows + 1);
        let mut deleted = 0u8;
        let mut possible = vec![0u8];
        let first = objects.len();
        let embedded = draw(4);
        for layer in 0..embedded + draw(4) {
            if layer == embedded {
                // The next mask applies to the whole file, including embedded deletes.
                plan = Arc::new(Plan::concat(plan.dtype().clone(), vec![plan]).unwrap());
                if draw(2) == 0 {
                    plan = group(vec![ints(0..rows as i64)])
                        .with_file_deletes(&plan)
                        .unwrap();
                }
            }
            let bits = match draw(6) {
                0 => 0,
                1 => all,
                2 => deleted,
                _ => draw(1 << rows) as u8,
            };
            deleted |= bits;
            let flags = if draw(2) == 0 {
                for mask in &mut possible {
                    *mask |= bits;
                }
                if draw(2) == 0 {
                    let array = BoolArray::from_iter((0..rows).map(|i| bits & (1 << i) != 0));
                    ColumnPlan::resident(array.into_array())
                } else {
                    Arc::new(ColumnPlan::flags(rows, Cell::ready(positions(bits))))
                }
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
                let flags = Arc::new(ColumnPlan::checked_flags(rows, set, size, &SESSION).unwrap());
                if draw(2) == 0 {
                    Arc::new(ColumnPlan::concat(flags.dtype().clone(), vec![flags]).unwrap())
                } else {
                    flags
                }
            };
            plan = Arc::new(Plan::deletes(plan, flags).unwrap());
        }
        let mask = positions(deleted).union(&gap);
        addresses = addresses.union(&mask.shifted_forward(file * Directory::STRIDE).unwrap());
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
    let directory = Directory::lazy(files[0].dtype().clone(), slots.len(), |_| {
        panic!("opened counted file")
    })
    .with_counts(slots)
    .unwrap();
    let directory = Plan::deleting(Arc::new(directory), Cell::ready(addresses)).unwrap();
    assert_eq!(
        directory.count(&SESSION).exact(),
        Some(truth),
        "seed {seed}"
    );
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

#[test]
fn resident_deletion_masks_are_checked_at_bind() {
    for (bits, count) in [(0b1000, None), (0b0101, Some(1))] {
        let set = Cell::ready(positions(bits));
        assert!(ColumnPlan::checked_flags(3, set, count, &SESSION).is_err());
    }
}

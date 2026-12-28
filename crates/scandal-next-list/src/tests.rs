use super::*;

mod composition;
mod differential;

#[test]
fn empty_slice_at_nonzero_base() -> Result<(), Error> {
    let result = Mapping::Offsets(&[8i32, 8, 8]).resolve(&RowSet::from_range(0..2), None, 10)?;
    assert!(result.rows().is_empty());
    assert_eq!(
        result.lists().map(|l| l.elements).collect::<Vec<_>>(),
        [0..0, 0..0]
    );
    Ok(())
}

#[test]
fn corrupt_metadata_and_occurrence_overflow() -> Result<(), Error> {
    let one = RowSet::from_range(0..1);
    let two = RowSet::from_range(0..2);
    for o in [[-1i64, 0], [2, 1], [0, 11]] {
        assert!(Mapping::Offsets(&o).resolve(&one, None, 10).is_err());
    }
    assert!(Mapping::Offsets(&[0u32, 1]).resolve(&two, None, 1).is_err());
    assert!(
        Mapping::Offsets(&[0, 1])
            .resolve(&one, Some(&[]), 1)
            .is_err()
    );
    let sparse = RowSet::from_ranges([0..1, 2..3]);
    assert!(
        Mapping::Offsets(&[0, 6, 5, 7])
            .resolve(&sparse, None, 7)
            .is_err()
    );
    for sizes in [&[][..], &[2][..]] {
        let views = Mapping::Views {
            offsets: &[u64::MAX - 1],
            sizes,
        };
        assert!(views.resolve(&one, None, u64::MAX).is_err());
    }
    let views = Mapping::Views {
        offsets: &[0, 0],
        sizes: &[u64::MAX, 1],
    };
    let result = views.resolve(&two, None, u64::MAX)?;
    assert_eq!(result.rows().len(), u64::MAX);
    assert_eq!(
        result.unnest_count(Policy::Drop, true),
        Err(Error::CountOverflow)
    );
    assert!(result.filter(&Mask::from_iter([true])).is_err());
    Ok(())
}

const RATES: [usize; 5] = [0, 1, 500, 999, 1000];

fn check<T: Copy + Eq + TryInto<u64>>(
    result: &Resolved<'_, T>,
    original: &[Option<Vec<u64>>],
    keep: impl Fn(u64) -> bool,
) -> Result<(), Error> {
    let expected: Vec<Option<Vec<_>>> = original
        .iter()
        .map(|list| {
            list.as_ref()
                .map(|v| v.iter().copied().filter(|&x| keep(x)).collect())
        })
        .collect();
    let mut distinct: Vec<_> = expected.iter().flatten().flatten().copied().collect();
    distinct.sort_unstable();
    distinct.dedup();
    let read: Vec<_> = result.rows().to_runs_vec().into_iter().flatten().collect();
    assert_eq!(read, distinct);
    let actual: Vec<_> = result
        .lists()
        .map(|list| {
            (list.kind != Kind::Null)
                .then(|| list.elements.map(|i| read[i as usize]).collect::<Vec<_>>())
        })
        .collect();
    assert_eq!(actual, expected);
    for (policy, nulls, empty) in [
        (Policy::Drop, false, false),
        (Policy::PreserveNulls, true, false),
        (Policy::PreserveNullsAndEmpty, true, true),
    ] {
        for synthetic in [false, true] {
            let mut count = 0;
            for ((before, after), list) in original.iter().zip(&expected).zip(result.lists()) {
                let (kind, rows) = match before {
                    None => (Kind::Null, usize::from(nulls && synthetic)),
                    Some(v) if v.is_empty() => (Kind::Empty, usize::from(empty && synthetic)),
                    Some(_) => (Kind::Elements, after.as_ref().map_or(0, Vec::len)),
                };
                assert_eq!(list.kind, kind);
                assert_eq!(list.unnest_count(policy, synthetic), rows as u64);
                count += rows as u64;
            }
            assert_eq!(result.unnest_count(policy, synthetic)?, count);
        }
    }
    Ok(())
}

#[test]
fn vectors_of_vectors() -> Result<(), Error> {
    let sizes: Vec<_> = (0..2000i64).map(|i| i * 13 % 11).collect();
    let starts: Vec<_> = (0..2000i64).map(|i| 2 + i * 379 % 1217).collect();
    let valid: Vec<_> = (0..2000).map(|i| i % 7 != 0).collect();
    let mut offsets = vec![1i32, 7];
    for &n in &sizes {
        offsets.push(offsets[offsets.len() - 1] + n as i32);
    }
    let offsets = &offsets[1..];
    for rate in RATES {
        let ids: Vec<u64> = (0..2000).filter(|i| i * 613 % 1000 < rate as u64).collect();
        let parents = RowSet::from_indices(ids.clone()).map_err(|_| Error::ParentBounds)?;
        for views in [false, true] {
            for validity in [None, Some(valid.as_slice())] {
                let oracle: Vec<_> = ids
                    .iter()
                    .map(|&id| {
                        let i = id as usize;
                        let start = if views {
                            starts[i]
                        } else {
                            i64::from(offsets[i])
                        };
                        validity.is_none_or(|v| v[i]).then(|| {
                            (start..start + sizes[i])
                                .map(|x| x as u64)
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                if views {
                    let mapping = Mapping::Views {
                        offsets: &starts,
                        sizes: &sizes,
                    };
                    compare(mapping, &parents, validity, &oracle)?;
                } else {
                    compare(Mapping::Offsets(offsets), &parents, validity, &oracle)?;
                }
            }
        }
    }
    Ok(())
}

fn compare<T: Copy + Eq + TryInto<u64>>(
    mapping: Mapping<'_, T>,
    parents: &RowSet,
    validity: Option<&[bool]>,
    oracle: &[Option<Vec<u64>>],
) -> Result<(), Error> {
    let resolve = || mapping.resolve(parents, validity, 12_000);
    let result = resolve()?;
    check(&result, oracle, |_| true)?;
    let rows: Vec<_> = result.rows().to_runs_vec().into_iter().flatten().collect();
    for pass in RATES {
        let keep = |x: u64| x * 271 % 1000 < pass as u64;
        let mask = Mask::from_iter(rows.iter().copied().map(keep));
        check(&resolve()?.filter(&mask)?, oracle, keep)?;
    }
    Ok(())
}

#[test]
fn gapless_nulls_borrow_boundaries() -> Result<(), Error> {
    let offsets = [0i64, 2, 5, 5, 8, 12];
    let valid = [true, true, false, true, true];
    let result = Mapping::Offsets(&offsets).resolve(&RowSet::from_range(1..4), Some(&valid), 12)?;
    assert_eq!(result.rows(), &RowSet::from_range(2..8));
    assert!(
        result
            .offsets()
            .is_some_and(|o| std::ptr::eq(o, &offsets[1..=4]))
    );
    check(
        &result,
        &[Some(vec![2, 3, 4]), None, Some(vec![5, 6, 7])],
        |_| true,
    )
}

#[test]
fn empty_selection_does_not_inspect_unselected_boundaries() -> Result<(), Error> {
    let result = Mapping::Offsets(&[-1i32, -1]).resolve(&RowSet::empty(), None, 0)?;
    assert!(result.rows().is_empty());
    assert_eq!(result.lists().count(), 0);
    Ok(())
}

#[test]
fn shared_elements_are_read_once_even_after_filtering() -> Result<(), Error> {
    let views = Mapping::Views {
        offsets: &[4i32, 1, 5],
        sizes: &[3, 2, 2],
    };
    let result = views.resolve(&RowSet::from_range(0..3), None, 7)?;
    assert_eq!(result.rows().to_runs_vec(), [1..3, 4..7]);
    assert_eq!(result.unnest_count(Policy::Drop, true)?, 7);
    let result = result.filter(&Mask::from_indices(5, [0, 3]))?;
    assert_eq!(result.rows().to_runs_vec(), [1..2, 5..6]);
    assert_eq!(result.unnest_count(Policy::Drop, true)?, 3);
    assert_eq!(
        result.lists().map(|l| l.elements).collect::<Vec<_>>(),
        [1..2, 0..1, 1..2]
    );
    Ok(())
}

#[test]
fn absent_views_do_not_address_elements() -> Result<(), Error> {
    let views = Mapping::Views {
        offsets: &[u64::MAX, u64::MAX, 1],
        sizes: &[1, 0, 2],
    };
    let result = views.resolve_packed(&RowSet::from_range(0..3), Some(&[false, true, true]), 3)?;
    assert_eq!(result.rows(), &RowSet::from_range(1..3));
    assert_eq!(result.unnest_count(Policy::Drop, true)?, 2);
    Ok(())
}

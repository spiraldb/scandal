use super::*;

#[test]
fn nested_lists_share_the_page_across_an_empty_middle_walk() -> Result<(), Error> {
    let outer = Mapping::Offsets(&[0, 2, 2, 4, 5]).resolve(
        &RowSet::from_range(0..4),
        Some(&[true, true, true, false]),
        5,
    )?;
    let inner = Mapping::Offsets(&[2i64, 4, 7, 9, 10, 13]);
    let resolve =
        |parents: &RowSet| inner.resolve(parents, Some(&[true, false, true, true, true]), 13);
    let [left, rest] = outer.cut(1);
    let [middle, right] = rest.cut(2);
    let page = 3..9;
    let parts = [&left, &middle, &right].map(|part| resolve(part.rows()).unwrap());
    // The first and third walks each use a different slice of the same opening.
    assert_eq!(
        parts
            .each_ref()
            .map(|p| p.rows().overlaps_range(page.clone())),
        [true, false, true]
    );
    let slices = parts
        .each_ref()
        .map(|p| p.rows().intersect(&RowSet::from_range(page.clone())));
    assert_eq!(
        slices,
        [
            RowSet::from_range(3..4),
            RowSet::empty(),
            RowSet::from_range(7..9)
        ]
    );
    let children = resolve(outer.rows())?;
    let elements = parts
        .iter()
        .fold(RowSet::empty(), |rows, p| rows.union(p.rows()));
    assert_eq!(&elements, children.rows());
    assert_eq!(children.new_offsets()?, [0, 2, 2, 4, 5]);

    // ANY inner list for which ALL elements pass. One missing inner list is NULL.
    let facts = Facts::new([(0..1, Truth::FALSE), (1..5, Truth::TRUE)])?;
    let inner_facts = Facts::new(
        children
            .lists()
            .enumerate()
            .map(|(i, list)| (i as u64..i as u64 + 1, facts.lift(&list, Quantifier::All))),
    )?;
    let results: Vec<_> = outer
        .lists()
        .map(|l| inner_facts.lift(&l, Quantifier::Any))
        .collect();
    assert_eq!(
        results,
        [Truth::NULL, Truth::FALSE, Truth::TRUE, Truth::NULL]
    );
    Ok(())
}

#[test]
fn dictionary_on_either_side_of_a_list() -> Result<(), Error> {
    // Dictionary of lists of dictionary values. A null code has no entry.
    let codes = [Some(2usize), Some(0), None, Some(1), Some(0), Some(3)];
    let values = Mapping::Offsets(&[0u32, 2, 2, 4, 5]).resolve(
        &RowSet::from_range(0..4),
        Some(&[true, true, true, false]),
        5,
    )?;
    let entries = [Truth::FALSE, Truth::TRUE];
    let elements = [Some(0usize), None, Some(1), Some(0)];
    let facts = Facts::new(
        (0u64..)
            .zip(elements)
            .map(|(i, code)| (i..i + 1, code.map_or(Truth::NULL, |c| entries[c]))),
    )?;
    let table: Vec<_> = values
        .lists()
        .map(|l| (l.length(), facts.lift(&l, Quantifier::Any)))
        .collect();
    assert_eq!(
        codes.map(|c| c.map_or((None, Truth::NULL), |i| table[i])),
        [
            (Some(2), Truth::TRUE),
            (Some(2), Truth::NULL),
            (None, Truth::NULL),
            (Some(0), Truth::FALSE),
            (Some(2), Truth::NULL),
            (None, Truth::NULL),
        ]
    );
    let kept = values.retain(&RowSet::from_range(2..3));
    // Entry 0 lost both elements. Only the original empty and null get padding.
    assert_eq!(
        kept.unnest(Policy::PreserveNullsAndEmpty, true)
            .collect::<Vec<_>>(),
        [(1, None), (2, Some(0)), (3, None)]
    );
    Ok(())
}

#[test]
fn sparse_trillion_row_domain_and_limit_through_a_repeated_view() -> Result<(), Error> {
    let n = 1_000_000_000_000u64;
    let parents = RowSet::from_ranges([2..3, n..n + 1]);
    assert_eq!(boundaries(&parents)?.to_runs_vec(), [2..4, n..n + 2]);
    let offsets = [3, n - 1, n, n + 1];
    let lists = Mapping::Offsets(&offsets).resolve_packed(&parents, None, n + 1)?;
    let sparse = Facts::new([(n - 5..n - 4, Truth::TRUE)])?;
    assert_eq!(
        sparse.lift(&lists.lists().next().unwrap(), Quantifier::Any),
        Truth::TRUE
    );
    assert_eq!(lists.first(2).rows(), &RowSet::from_range(3..5));
    let views = Mapping::Views {
        offsets: &[3, 3],
        sizes: &[n - 3, n - 3],
    };
    let surviving = views
        .resolve_packed(&parents, None, n)?
        .retain(&RowSet::from_ranges([5..6, n - 2..n]))
        .first(4)
        .into_owned();
    assert_eq!(surviving.new_offsets()?, [0, 3, 4]);
    assert_eq!(
        surviving
            .lists()
            .map(|l| (l.parent, l.elements()))
            .collect::<Vec<_>>(),
        [(2, 0..3), (n, 0..1)]
    );
    let [a, b] = surviving.cut(n);
    assert_eq!(a.rows().len(), 3);
    assert_eq!(b.rows(), &RowSet::from_range(5..6));
    Ok(())
}

#[test]
fn reject_bad_packed_shapes_and_overflow() -> Result<(), Error> {
    let parents = RowSet::from_ranges([0..1, 2..3]);
    assert!(
        Mapping::Offsets(&[0, 1, 2])
            .resolve_packed(&parents, None, 2)
            .is_err()
    );
    assert!(
        Mapping::Offsets(&[0, 2, 1, 3])
            .resolve_packed(&parents, None, 3)
            .is_err()
    );
    assert!(
        Mapping::Views {
            offsets: &[0],
            sizes: &[1]
        }
        .resolve_packed(&parents, None, 1)
        .is_err()
    );
    assert!(Facts::new([(0..2, Truth::FALSE), (1..2, Truth::TRUE)]).is_err());
    assert_eq!(
        boundaries(&RowSet::from_range(1..u64::MAX)),
        Err(Error::CountOverflow)
    );
    let map = Mapping::Views {
        offsets: &[0, 0],
        sizes: &[u64::MAX, 1],
    };
    assert_eq!(
        map.resolve_packed(&parents, None, u64::MAX)?.new_offsets(),
        Err(Error::CountOverflow)
    );
    Ok(())
}

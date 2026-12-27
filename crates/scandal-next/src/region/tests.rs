use std::collections::VecDeque;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Chunked, ChunkedArray, Dict, DictArray, PrimitiveArray};
use vortex_array::{ExecutionCtx, IntoArray};

use super::values::Decoded;
use super::*;
use crate::plan::Cell;
use crate::reads::Reads;
use crate::scan::LinkEstimate;
use crate::tests::work::work;

#[test]
fn compacted_pages_share_values_across_cuts() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let values = PrimitiveArray::from_iter([13i64, 27]).into_array();
    let codes = PrimitiveArray::from_iter([1u8, 0, 1, 1, 0, 0]).into_array();
    let page = DictArray::try_new(codes, values.clone())
        .unwrap()
        .into_array();
    let array = ChunkedArray::try_new(vec![page.clone(), page], values.dtype().clone())
        .unwrap()
        .into_array();
    let mut right = Region::new(0..12).batch(12);
    let mut column = Column::new(0, ());
    column.decoded = Some(Decoded {
        rows: right.live(),
        array,
    });
    right.columns.push(column);
    let mut left = right.batch(9);
    for (part, selection, expected) in [
        (&mut left, vec![1, 3, 4, 6, 7], vec![13, 27, 13, 27, 13]),
        (&mut right, vec![9, 11], vec![27, 13]),
    ] {
        let rows = RowSet::from_indices(selection).unwrap();
        part.restrict(&rows);
        part.park(|_, _| true, &mut ctx).unwrap();
        let out = part
            .value(0, values.dtype(), &rows, true, &mut ctx)
            .unwrap();
        let chunks = out
            .as_opt::<Chunked>()
            .map_or_else(|| vec![out.clone()], |c| c.chunks());
        for chunk in chunks {
            assert_eq!(chunk.as_::<Dict>().values().addr(), values.addr());
        }
        assert_eq!(
            out.execute::<PrimitiveArray>(&mut ctx)
                .unwrap()
                .as_slice::<i64>(),
            expected
        );
    }
}

#[test]
fn gap_and_visibility() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let mut group = Region::new(10..20).batch(20);
    group.restrict(&RowSet::from_ranges([10..12, 16..20]));
    let deleted = Cell::ready(RowSet::from_range(7..100));
    group.rows.parts[0].deletes = Some(Deletes {
        rows: 10..20,
        slot: reads.cell(&deleted.erase()),
    });
    let mut left = group.batch(13);
    assert_eq!((left.span(), group.span()), (&(10..13), &(13..20)));
    left.append(group.batch(20));
    left.rows.resolve().unwrap();
    assert_eq!(left.live(), RowSet::from_ranges([10..12, 16..17]));
    assert_eq!(
        root_rows(&RowSet::from_range(7..100), 10, &(10..20)).unwrap(),
        RowSet::from_range(17..20)
    );
}

#[derive(Debug)]
struct Row {
    at: u64,
    live: bool,
    deleted: bool,
    holds: bool,
    valid: bool,
    values: Vec<u64>,
}

fn selected(rows: &[Row], take: impl Fn(&Row) -> bool) -> RowSet {
    RowSet::from_indices(rows.iter().filter(|r| take(r)).map(|r| r.at).collect()).unwrap()
}

fn check(region: &Region, rows: &[Row], ctx: &mut ExecutionCtx) {
    let live = selected(rows, |r| r.live);
    let mut unread = region.live();
    assert_eq!(unread, live);
    for subset in [true, false] {
        unread = unread.difference(&selected(rows, |r| r.live && r.valid == subset));
    }
    assert!(unread.is_empty());
    assert_eq!(
        region.selected(Some(ConditionId(0))),
        selected(rows, |r| r.live && !r.holds)
    );
    let facts = &region.rows;
    let all = selected(rows, |_| true);
    assert_eq!(
        facts.missing(all.clone(), &validity()),
        selected(rows, |r| !r.live || !r.valid)
    );
    assert_eq!(
        facts.missing(all, &ConditionId(0)),
        selected(rows, |r| !r.live || !r.holds)
    );
    if let Some(row) = rows.iter().find(|r| r.live) {
        assert!(
            region
                .columns
                .iter()
                .map(|c| c.field)
                .eq(0..row.values.len())
        );
    }
    for c in &region.columns {
        let expected: Vec<_> = rows
            .iter()
            .filter(|r| r.live)
            .map(|r| r.values[c.field])
            .collect();
        if let Some(decoded) = &c.decoded {
            assert_eq!(decoded.rows, live);
            let array = decoded
                .array
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .unwrap();
            assert_eq!(array.as_slice::<u64>(), expected);
        } else {
            let mut actual = vec![];
            for (leaf, local, mask) in c.pieces(region.span(), &live) {
                let values = leaf.slot.typed::<Vec<u64>>().unwrap();
                let part = &values[local.start as usize..local.end as usize];
                assert_eq!(part.len(), mask.len());
                actual.extend(
                    part.iter()
                        .zip(mask.iter())
                        .filter(|(_, keep)| *keep)
                        .map(|(v, _)| *v),
                );
            }
            assert_eq!(actual, expected);
        }
    }
}

fn validity() -> ConditionId {
    ConditionId(1)
}

#[test]
fn rejected_rows_own_no_facts() {
    let mut part = Region::new(7..11).batch(11);
    let live = part.live();
    part.rows.parts[0].known.prove(&validity(), &live);
    part.decide(
        Some(ConditionId(0)),
        &part.selected(Some(ConditionId(0))),
        &Mask::from_iter([true, false, false, true]),
    )
    .unwrap();
    let gone = live.difference(&part.live());
    assert_eq!(part.rows.missing(gone.clone(), &validity()), gone);
}

#[test]
fn a_finished_group_does_not_keep_the_whole_table() {
    let mut file = Region::new(0..160_000);
    let passing = RowSet::from_ranges((0..8_000).map(|i| i * 20..i * 20 + 10));
    file.rows.change(0..160_000, |s| {
        s.known.keep(passing.clone());
        s.known.prove(&ConditionId(0), &passing);
    });
    // Asking which rows are open subtracts this fact on every batch.
    // A difference against all the previous runs walks that whole prefix.
    let mut group = file.child(159_980..159_990).batch(159_990);
    assert_eq!(group.rows.parts[0].known.proven[0].1.len(), 10);
    assert_eq!(group.live(), RowSet::from_range(159_980..159_990));
    assert!(group.selected(Some(ConditionId(0))).is_empty());
    let left = group.batch(159_985);
    assert_eq!(left.live(), RowSet::from_range(159_980..159_985));
    assert_eq!(group.live(), RowSet::from_range(159_985..159_990));
}

#[test]
fn cuts_conserve_packed_rows() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let mut seed = 0x713a_7bad_u64;
    let mut draw = |n| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for trial in 0..300 {
        let stride = [31, 1 << 40][trial % 2];
        let start = if trial % 3 == 0 {
            u64::MAX - stride * 2 - 31
        } else {
            0
        };
        let width = trial % 4;
        let mut model = vec![];
        let mut packed: Option<Region> = None;
        for group in 0..3 {
            let base = start + stride * group;
            let span = base..base + 31;
            let rows: Vec<Row> = span
                .clone()
                .map(|at| Row {
                    at,
                    live: draw(1000) < [0, 1, 500, 999, 1000][trial % 5],
                    holds: draw(4) == 0,
                    valid: draw(2) == 1,
                    deleted: draw(3) == 1,
                    values: (0..width).map(|_| draw(10000)).collect(),
                })
                .collect();
            let mut region = Region::new(span.clone()).batch(span.end);
            for field in 0..width {
                let mut leaves = VecDeque::new();
                let mut i = 0;
                while i < rows.len() {
                    let end = (i + draw(9) as usize + 1).min(rows.len());
                    let values: Vec<_> = rows[i..end].iter().map(|r| r.values[field]).collect();
                    let slot = reads.cell(&Cell::ready(values).erase());
                    leaves.push_back(LeafRef {
                        rows: base + i as u64..base + end as u64,
                        input_bytes: 0,
                        away: 0,
                        slot,
                        dictionaries: vec![],
                        packed: None,
                    });
                    i = end;
                }
                region.columns.push(Column {
                    field,
                    leaves,
                    decoded: None,
                    walk: (),
                });
            }
            region.rows.parts[0]
                .known
                .prove(&validity(), &selected(&rows, |r| r.valid));
            region.rows.parts[0]
                .known
                .prove(&ConditionId(0), &selected(&rows, |r| r.holds));
            region.restrict(&selected(&rows, |r| r.live));
            let deletes = RowSet::from_indices(
                rows.iter()
                    .filter(|r| r.deleted)
                    .map(|r| r.at - base)
                    .chain([37])
                    .collect(),
            )
            .unwrap();
            let slot = reads.cell(&Cell::ready(deletes).erase());
            if let Some(s) = region.rows.parts.front_mut() {
                s.deletes = Some(Deletes { rows: span, slot });
            }
            if let Some(packed) = &mut packed {
                packed.append(region)
            } else {
                packed = Some(region)
            }
            model.extend(rows);
        }
        let mut region = packed.unwrap();
        check(&region, &model, &mut ctx);
        let mut cuts: Vec<_> = (0..9).map(|_| model[draw(93) as usize].at).collect();
        cuts.extend([start + stride / 2, region.span().end]);
        cuts.sort_unstable();
        cuts.dedup();
        let mut parts = vec![];
        for cut in cuts {
            let mut part = region.batch(cut);
            let at = model.partition_point(|r| r.at < cut);
            let rows: Vec<_> = model.drain(..at).collect();
            check(&part, &rows, &mut ctx);
            check(&region, &model, &mut ctx);
            if let Some(c) = part.columns.first_mut() {
                let array =
                    PrimitiveArray::from_iter(rows.iter().map(|r| r.values[0])).into_array();
                c.decoded = Some(Decoded {
                    rows: selected(&rows, |_| true),
                    array,
                });
                c.leaves.clear();
            }
            parts.push((part, rows));
        }
        for (mut part, mut rows) in parts.into_iter().rev() {
            let open = part.selected(Some(ConditionId(0)));
            let mask = Mask::from_iter(
                rows.iter()
                    .filter(|r| r.live && !r.holds)
                    .map(|r| r.at % 3 == 1),
            );
            part.decide(Some(ConditionId(0)), &open, &mask).unwrap();
            part.rows.resolve().unwrap();
            for r in &mut rows {
                r.holds |= r.live && r.at % 3 == 1;
                r.live &= !r.deleted && r.holds;
            }
            part.park(|_, _| true, &mut ctx).unwrap();
            check(&part, &rows, &mut ctx);
            let cut = part.span().start + (part.span().end - part.span().start) / 2;
            let mut first = part.batch(cut);
            first.park(|_, _| true, &mut ctx).unwrap();
            part.park(|_, _| true, &mut ctx).unwrap();
            let at = rows.partition_point(|r| r.at < cut);
            check(&first, &rows[..at], &mut ctx);
            check(&part, &rows[at..], &mut ctx);
        }
    }
}

#[test]
fn shared_tail_and_local_evidence_agree_after_cuts() {
    let base = u64::MAX - (1 << 40);
    for gap in 0..16 {
        let mut region = Region::new(base..u64::MAX);
        let first = base + 8;
        let end = first + gap;
        region.rows.change(base..u64::MAX, |s| {
            s.known.exclude(&RowSet::from_range(end + 4..u64::MAX - 8));
            s.known
                .prove(&validity(), &RowSet::from_range(first..u64::MAX));
        });
        region.rows.change(base..end + 2, |s| {
            s.known.exclude(&RowSet::from_range(first..end));
            s.known
                .prove(&ConditionId(0), &RowSet::from_range(base..end + 2));
        });
        let rows: Vec<_> = (base..end + 4)
            .chain(u64::MAX - 8..u64::MAX)
            .map(|at| Row {
                at,
                live: !(first..end).contains(&at),
                holds: at < end + 2,
                valid: at >= first,
                deleted: false,
                values: vec![],
            })
            .collect();
        let mut start = base;
        for at in [first + gap / 2, end + 1, base + (1 << 39), u64::MAX] {
            let left = region.split(at, std::iter::empty());
            for (part, span) in [(&left, start..at), (&region, at..u64::MAX)] {
                assert_eq!(part.span(), &span);
                let inside = |r: &Row| r.live && span.contains(&r.at);
                let known = &part.rows;
                assert_eq!(known.selected(None), selected(&rows, inside));
                assert_eq!(
                    known.selected(Some(ConditionId(0))),
                    selected(&rows, |r| inside(r) && !r.holds)
                );
                assert_eq!(
                    known.missing(known.selected(None), &validity()),
                    selected(&rows, |r| inside(r) && !r.valid)
                );
                assert_eq!(
                    part.rows.next_row(base),
                    rows.iter().find(|r| inside(r)).map(|r| r.at)
                );
            }
            start = at;
        }
    }
}

#[test]
fn joining_a_cut_leaf_visits_its_values_once() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let mut right = Region::new(41..46).batch(46);
    let rows: Vec<_> = (41..46)
        .map(|at| Row {
            at,
            live: at != 43,
            deleted: false,
            holds: false,
            valid: false,
            values: vec![at * 11],
        })
        .collect();
    let values: Vec<_> = rows.iter().map(|r| r.values[0]).collect();
    let slot = reads.cell(&Cell::ready(values).erase());
    let mut column = Column::new(0, ());
    column.leaves.push_back(LeafRef {
        rows: 41..46,
        input_bytes: 0,
        away: 0,
        slot,
        dictionaries: vec![],
        packed: None,
    });
    right.columns.push(column);
    right.restrict(&selected(&rows, |r| r.live));
    let mut left = right.batch(43);
    check(&left, &rows[..2], &mut ctx);
    check(&right, &rows[2..], &mut ctx);
    left.append(right);
    check(&left, &rows, &mut ctx);
}

impl Rows {
    fn missing(&self, mut rows: RowSet, fact: &ConditionId) -> RowSet {
        for s in &self.parts {
            if let Some(set) = s.known.get(fact) {
                rows = rows.difference(&set.intersect(&RowSet::from_range(s.span.clone())));
            }
        }
        rows
    }
}

#[test]
fn sparse_leaf_and_delayed_deletes_scale() {
    const BATCH: u64 = 64 << 10;
    let sparse = |batches: u64| {
        let n = BATCH * batches;
        let mut leaf = Region::new(0..2 * n);
        leaf.rows.change(0..2 * n, |s| {
            s.known.keep(RowSet::from_ranges(
                (0..n / 16).map(|i| 32 * i..32 * i + 16),
            ));
            s.known.record(
                ConditionId(1),
                RowSet::from_ranges((0..n / 16).map(|i| 32 * i..32 * i + 8)),
            );
        });
        work();
        for i in 0..batches {
            let span = leaf.span().clone();
            let left = n - i * BATCH;
            assert_eq!(leaf.rows.count(span.clone()), left);
            assert_eq!(leaf.rows.undecided(span.clone(), ConditionId(1)), left / 2);
            let at = leaf.rows.split_at(BATCH, span);
            assert_eq!(at, (i + 1) * 2 * BATCH - 16);
            assert_eq!(leaf.batch(at).live().len(), BATCH);
        }
        work()
    };
    let delayed = |pages: u64| {
        let mut group = Region::new(0..pages);
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let deleted = Cell::ready(RowSet::from_ranges((0..pages).step_by(2).map(|i| i..i + 1)));
        let slot = reads.cell(&deleted.erase());
        for i in 0..pages {
            group.rows.change(i..i + 1, |s| {
                s.deletes = Some(Deletes {
                    rows: 0..pages,
                    slot: slot.clone(),
                })
            });
        }
        work();
        group.rows.resolve().unwrap();
        let total = work();
        assert_eq!(group.rows.parts.len() as u64, pages / 2);
        assert!(group.rows.parts.iter().all(|s| s.span.start % 2 == 1));
        assert_eq!(total[4] as u64, pages / 2);
        total
    };
    for (shape, small, large) in [
        ("sparse", sparse(4), sparse(64)),
        ("deletes", delayed(1000), delayed(16000)),
    ] {
        println!(
            "{shape} runs/facts/proofs/entries/moves/allocations/bytes {small:?} -> {large:?}"
        );
        for (a, b) in small.into_iter().zip(large) {
            assert!(b <= a * 18 + 32, "{shape} {a} grew to {b}");
        }
    }
}

mod lattice;

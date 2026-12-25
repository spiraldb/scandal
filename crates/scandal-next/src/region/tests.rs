use super::*;
use crate::evidence::Deletes;
use crate::known::root_rows;
use crate::plan::Cell;
use crate::reads::Reads;
use crate::scan::LinkEstimate;

#[test]
fn gap_and_visibility() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let mut group = Region::new(10..20);
    group.restrict(&RowSet::from_ranges([10..12, 16..20]));
    let deleted = Cell::ready(RowSet::from_range(7..100));
    group.later.deletes.push(Deletes { rows: 10..20, slot: reads.cell(&deleted.erase()) });
    let mut left = group.split(13).unwrap();
    assert_eq!((&left.span, &group.span), (&(10..13), &(13..20)));
    left.append(group);
    left.resolve().unwrap();
    assert_eq!(left.unread().0, RowSet::from_ranges([10..12, 16..17]));
    assert_eq!(root_rows(&RowSet::from_range(7..100), 10, &(10..20)).unwrap(), RowSet::from_range(17..20));
}

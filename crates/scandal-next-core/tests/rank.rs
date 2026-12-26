//! Regions claimed by rank: the Top-N fixture of `docs/next/rounds/topn.md` (ClickBench Q24,
//! `ORDER BY EventTime LIMIT 10`), one region at a time. A group is two reads, the filter's column
//! S and then the key's column E. The bound is scripted: it tightens after the output of a group.
#![allow(clippy::unwrap_used, clippy::panic, clippy::cast_possible_truncation)]

mod toy;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal_next_core::seam::serial::{Counts, Serial};
use scandal_next_core::seam::{Ask, Frontier, Input, Made, Name, Node, Region, Selection, Source, Span, Standings, Step, Value, Work};

use crate::toy::{Build, FILE, Rows, Toy};

/// The row group's number in the file, the least key in it, and the bytes of S and of E.
const GROUPS: [(u64, u64, u64, u64); 8] = [
    (0, 1_123_202, 119_154, 283_115),
    (30, 0, 451_587, 534_972),
    (33, 52, 1_210_962, 546_607),
    (34, 7, 326_777, 419_580),
    (78, 12, 254_996, 497_683),
    (79, 1, 914_976, 573_568),
    (80, 0, 296_413, 518_096),
    (81, 13, 79_801, 129_659),
];
/// The inclusive bound on the key after the output of a group.
const BOUNDS: [(u64, u64); 3] = [(0, 1_123_236), (30, 357), (80, 20)];
/// The bytes of the map of the groups' least keys, at the start of the file.
const MAP: u64 = 5_436;
const ROWS: u64 = 8;

/// With `deferred`, the least keys are not known before the map is read.
struct TopN { deferred: bool, bound: AtomicU64, file: Source }

#[derive(Clone, Default)]
struct Facts { known: bool, map: u8, stage: u8 }

/// The bytes of S (0) or E (1) of a group.
fn span(file: Source, group: usize, column: usize) -> Span {
    let before: u64 = GROUPS[..group].iter().map(|g| g.2 + g.3).sum();
    let start = MAP + before + if column == 0 { 0 } else { GROUPS[group].2 };
    Span::new(file, start..start + if column == 0 { GROUPS[group].2 } else { GROUPS[group].3 })
}

fn groups(rows: &Range<u64>) -> Range<usize> { (rows.start / ROWS) as usize..(rows.end / ROWS) as usize }
fn ready() -> Result<Step, String> { Ok(Step::Ready(Value::new(0_u64), 0)) }

impl Frontier<Toy> for TopN {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) { (0..GROUPS.len() as u64 * ROWS, Facts { known: !self.deferred, ..Facts::default() }) }

    fn split(&self, _: &Region, facts: Facts, _: u64) -> (Facts, Facts) { (facts.clone(), facts) }

    /// The least key of the region's groups, once known. Before that, the first row.
    fn rank(&self, region: &Region, facts: &Facts) -> u64 {
        if !facts.known { return region.rows.start; }
        GROUPS[groups(&region.rows)].iter().map(|group| group.1).min().unwrap()
    }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Toy>], _: &dyn Standings) -> Ask<Toy> {
        let (rows, here, root) = (region.rows.clone(), Rows::all(region.rows.clone()), Node::root(b"hits"));
        let inside = groups(&rows);
        if !facts.known {
            // The first group is read as it comes. Whoever holds the rest buys the map once.
            if rows.start == 0 && inside.len() > 1 { return Ask::Cut(ROWS); }
            if rows.start > 0 {
                facts.map += 1;
                match facts.map {
                    1 => return Build::new(1, root.id(), rows).slot(Work::Cell(root.declare()), 0..1, &[], &[Span::new(self.file, 0..MAP)], |_| ready()).enter(),
                    2 => return Ask::Slots(vec![(1, 0, Rows::all(0..0))]),
                    _ if made.is_empty() => return Ask::Wait,
                    _ => facts.known = true,
                }
            }
        }
        if inside.len() > 1 { return Ask::Cut((inside.start + inside.len() / 2) as u64 * ROWS); }
        let (group, node) = (GROUPS[inside.start], root.child(1).child(inside.start as u32));
        facts.stage += 1;
        match facts.stage {
            // A group whose least key the bound has passed is closed unread.
            1 if group.1 > self.bound.load(Relaxed) => Ask::Close(Rows::all(0..0), None),
            1 => {
                let input = |slot| Input { scope: 2, slot, required: true };
                Build::new(2, node.id(), rows.clone())
                    .slot(Work::Decode(node.child(0).declare()), rows.clone(), &[], &[span(self.file, inside.start, 0)], |_| ready())
                    .slot(Work::Decode(node.child(1).declare()), rows.clone(), &[], &[span(self.file, inside.start, 1)], |_| ready())
                    .slot(Work::Emit, rows, &[input(0), input(1)], &[], |_| ready())
                    .enter()
            }
            2 => Ask::Slots(vec![(2, 0, here)]),
            3 => Ask::Slots(vec![(2, 1, here.clone()), (2, 2, here)]),
            _ if !made.iter().any(|made| (made.scope, made.slot) == (2, 2)) => Ask::Wait,
            _ => {
                if let Some((_, bound)) = BOUNDS.iter().find(|(id, _)| *id == group.0) { self.bound.store(*bound, Relaxed); }
                Ask::Close(here, Some((2, 2)))
            }
        }
    }
}

/// What was read, in order (a group's number, or `MAP` for the map), the groups of the batches
/// in the order they were handed over, and the counts.
fn run(deferred: bool, at_once: Option<usize>) -> (Vec<u64>, Vec<u64>, Counts) {
    let top = TopN { deferred, bound: AtomicU64::new(u64::MAX), file: FILE.source() };
    let mut read = vec![];
    let mut fetch = |name: Name<'_>, span: &Span| {
        assert_eq!(name, FILE);
        let group = (0..GROUPS.len()).find(|&g| (0..2).any(|column| crate::span(top.file, g, column) == *span));
        read.push(group.map_or(MAP, |g| GROUPS[g].0));
        Ok(Arc::from(vec![0_u8; span.len() as usize]))
    };
    let serial = Serial::<Toy> { fetch: &mut fetch, pick: None, clock: &|| 0 };
    let outcome = match at_once {
        Some(at_once) => serial.run_by_rank(&top, at_once),
        None => serial.run(&top),
    }.unwrap();
    let batches = outcome.batches.iter().map(|batch| GROUPS[groups(&batch.as_ref().unwrap().rows.0[0]).start].0).collect();
    read.dedup();
    (read, batches, outcome.counts)
}

#[test]
fn the_groups_with_the_least_keys_are_read_first_and_the_rest_close_unread() {
    let (read, batches, counts) = run(false, Some(1));
    assert_eq!(read, [30, 80, 79, 34, 78, 81]);
    assert_eq!(batches, read);
    assert_eq!((counts.reads, counts.bytes), (12, 4_998_108));
}

#[test]
fn a_map_bought_after_the_first_group_ranks_the_rest() {
    let (read, batches, counts) = run(true, Some(1));
    assert_eq!(read, [0, MAP, 30, 80, 79, 34, 78, 81]);
    assert_eq!(batches, [0, 30, 80, 79, 34, 78, 81]);
    assert_eq!((counts.reads, counts.bytes), (15, 5_405_813));
}

#[test]
fn in_the_order_of_rows_every_group_is_read_before_a_bound_is_known() {
    let (_, batches, counts) = run(false, None);
    assert_eq!(batches, GROUPS.map(|group| group.0));
    assert_eq!((counts.reads, counts.bytes), (16, GROUPS.iter().map(|group| group.2 + group.3).sum()));
}

#[test]
fn threaded_claims_rank_once_per_region_or_never_when_ordered() {
    struct Ranked(AtomicU64,std::sync::Mutex<Vec<u64>>);
    impl Frontier<Toy> for Ranked {
        type Facts = ();
        fn open(&self) -> (Range<u64>,()) { (0..4,()) }
        fn split(&self,_:&Region,_:(),_:u64) -> ((),()) { ((),()) }
        fn rank(&self,r:&Region,_:&()) -> u64 {
            self.0.fetch_add(1,Relaxed);
            [3,2,1,1][r.rows.start as usize..r.rows.end as usize].iter().copied().min().unwrap()
        }
        fn next(&self,r:&Region,_:&mut (),_:&[Made<'_,Toy>], _: &dyn Standings) -> Ask<Toy> {
            if r.rows.end-r.rows.start>1 { return Ask::Cut((r.rows.start+r.rows.end)/2); }
            self.1.lock().unwrap().push(r.rows.start);
            Ask::Close(Rows::all(r.rows.clone()),None)
        }
    }
    struct NoIo;
    impl scandal_next_core::seam::Device for NoIo {
        fn submit<'n>(&mut self,_:Vec<scandal_next_core::seam::Read>,_:&'n dyn Fn(Source)->Option<Name<'n>>) { panic!() }
    }
    for ordered in [false,true] {
        let frontier = Ranked(AtomicU64::new(0),Default::default());
        let bank = Arc::new(std::sync::Mutex::new(scandal_next_core::Bank::new(128,1)));
        let scan = scandal_next_core::Scan::open(&frontier,bank,scandal_next_core::Config { ordered,..Default::default() });
        let mut w = scandal_next_core::Worker::new(0);
        while matches!(scan.turn(&mut w,&|| 0,&mut NoIo),scandal_next_core::Turned::Did) {}
        assert_eq!(*frontier.1.lock().unwrap(),if ordered { [0,1,2,3] } else { [2,3,1,0] });
        assert_eq!(frontier.0.load(Relaxed),if ordered { 0 } else { 7 });
    }
}

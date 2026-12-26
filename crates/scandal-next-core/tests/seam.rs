//! The serial runner on a small table: one dictionary for all pages, a region for each page.
//! Each mistake a frontier can make against the rules of `Ask` ends the run with that rule.
#![allow(clippy::unwrap_used, clippy::panic, clippy::cast_possible_truncation)]

mod device;
mod toy;

use std::ops::Range;
use std::sync::{Arc, Mutex};

use scandal_next_core::seam::serial::{Broken, Counts, Held, Serial, Stepped};
use scandal_next_core::seam::{
    Ask, Failure, Frontier, Input, Inputs, Layout, Made, Name, Node, Read, Region, Selection, Source, Span, Standing, Standings, Step, Value, Work,
};

use crate::toy::{Build, FILE, Rows, Toy};

/// `Private`, `Leave`, `CutEarly`, `LongDictionary`, `NoRows` and `Fail` are ways that keep the rules.
/// The others break one each. `Leave` is `Private` with a first page that asks for its dictionary
/// and closes before the dictionary is read.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Way { Plain, Private, Leave, CutEarly, LongDictionary, NoRows, Fail, WaitIdle, NeverClose, TwoSelections, KeyTwice, ScopeOutside, InputUnasked, Unnamed }

/// `pages` pages of `PAGE` rows and bytes; the dictionary is the eight bytes before them.
/// `seen` is how the dictionary stood for each page when the page was about to ask for it.
struct Table { pages: u64, way: Way, source: Source, seen: Mutex<Vec<(Option<Standing>, Option<Standing>)>> }
const PAGE: u64 = 4;

#[derive(Default, Clone)]
struct Facts { above: bool, cut: bool, probed: bool, laid: bool, asked: bool }

fn sum(bytes: &[Arc<[u8]>]) -> u64 { bytes.iter().flat_map(|b| b.iter()).map(|b| u64::from(*b)).sum() }
fn number(inputs: &Inputs<'_, Toy>, i: usize) -> u64 { *inputs.values[i].unwrap().downcast_ref::<u64>().unwrap() }

impl Frontier<Toy> for Table {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) { (0..self.pages * PAGE, Facts::default()) }

    fn split(&self, _: &Region, facts: Facts, _: u64) -> (Facts, Facts) { (facts.clone(), facts) }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Toy>], standings: &dyn Standings) -> Ask<Toy> {
        let rows = region.rows.clone();
        let (root, all, here) = (Node::root(b"table"), Rows::all(0..self.pages * PAGE), Rows::all(rows.clone()));
        let (dictionary, private) = (root.child(0), matches!(self.way, Way::Private | Way::Leave));
        let page = root.child(1).child(u32::try_from(rows.start / PAGE).unwrap());
        let bytes = Span::new(self.source, 8 + rows.start..8 + rows.end);
        // A private dictionary is entered by each page for itself, and by a later page only
        // after a cell of its own is made, by which time the page before has closed.
        if private && rows.end - rows.start > PAGE { return Ask::Cut(rows.start + PAGE); }
        if private && rows.start > 0 && !std::mem::replace(&mut facts.probed, true) {
            return Build::new(3, page.id(), rows).slot(Work::Cell(page.declare()), 0..1, &[], &[bytes], |_| Ok(Step::Ready(Value::new(0_u64), 0))).enter();
        }
        if private && rows.start > 0 && !std::mem::replace(&mut facts.cut, true) { return Ask::Slots(vec![(3, 0, here)]); }
        if !facts.above {
            facts.above = true;
            let (long, source) = (self.way == Way::LongDictionary, self.source);
            let rows = if self.way == Way::ScopeOutside { 0..rows.end + 1 } else { rows };
            // With the mistake nobody says what the file is called.
            let build = if self.way == Way::Unnamed { Build(Layout::new(1, dictionary.id(), rows), vec![]) } else { Build::new(1, dictionary.id(), rows) };
            return build
                .slot(Work::Cell(dictionary.declare()), 0..1, &[], &[Span::new(self.source, 0..8)], move |inputs| match long && inputs.bytes.len() == 1 {
                    true => Ok(Step::More(vec![Span::new(source, 4..12)])),
                    false => Ok(Step::Ready(Value::new(sum(&inputs.bytes[..1])), 8)),
                })
                .enter();
        }
        // Cutting early asks for the dictionary first, and cuts while it is in flight.
        if self.way == Way::CutEarly && !std::mem::replace(&mut facts.cut, true) { return Ask::Slots(vec![(1, 0, all)]); }
        if rows.end - rows.start > PAGE { return Ask::Cut(rows.start + PAGE); }
        // With the mistake every page claims the first page's leaf: one key in two scopes.
        let leaf = if self.way == Way::KeyTwice { root.child(1).child(0) } else { page };
        if !facts.laid {
            facts.laid = true;
            let leaf_rows = if self.way == Way::KeyTwice { 0..PAGE } else { rows.clone() };
            let (open, input) = (leaf.declare(), |slot| Input { scope: 2, slot, required: true });
            let build = Build::new(2, leaf.id(), rows.clone())
                .slot(Work::Open(open), leaf_rows.clone(), &[Input { scope: 1, slot: 0, required: true }], &[bytes], |inputs| {
                    Ok(Step::Ready(Value::new(number(&inputs, 0) + sum(inputs.bytes)), 4))
                })
                .slot(Work::Decode(open), leaf_rows, &[input(0)], &[], |inputs| Ok(Step::Ready(Value::new(number(&inputs, 0) * inputs.under.count()), 4)))
                .slot(Work::Emit, rows.clone(), &[input(1)], &[], |inputs| Ok(Step::Ready(Value::new(number(&inputs, 0)), 4)));
            // A page that leaves asks with its dictionary for a slot that is made at once, to be asked again.
            let made = |build: Build| build.slot(Work::Narrow(open), rows, &[], &[], |_| Ok(Step::Ready(Value::new(0_u64), 0)));
            return if self.way == Way::Leave { made(build) } else { build }.enter();
        }
        let all = if private { here.clone() } else { all };
        if !facts.asked {
            facts.asked = true;
            self.seen.lock().unwrap().push((standings.standing(1, 0), standings.standing(7, 0)));
            return match self.way {
                Way::Fail if rows.start == PAGE => Ask::Fail("no such column".to_string()),
                Way::Leave if rows.start == 0 => Ask::Slots(vec![(1, 0, all), (2, 3, here)]),
                Way::WaitIdle => Ask::Wait,
                Way::NeverClose => Ask::Slots(vec![]),
                Way::InputUnasked => Ask::Slots(vec![(2, 0, here)]),
                Way::TwoSelections if rows.start > 0 => Ask::Slots(vec![(1, 0, here)]),
                Way::KeyTwice => Ask::Slots(vec![(1, 0, all), (2, 0, Rows::all(0..PAGE)), (2, 1, here.clone()), (2, 2, here)]),
                _ => Ask::Slots(vec![(1, 0, all), (2, 0, here.clone()), (2, 1, here.clone()), (2, 2, here)]),
            };
        }
        if self.way == Way::Leave && rows.start == 0 { return Ask::Close(Rows::all(0..0), Some((2, 3))); }
        match made.iter().any(|m| (m.scope, m.slot) == (2, 2)) {
            true => Ask::Close(if self.way == Way::NoRows { Rows::all(0..0) } else { here }, Some((2, 2))),
            false => Ask::Wait,
        }
    }
}

type Batches = Vec<Result<(Rows, u64), String>>;

fn table(pages: u64, way: Way) -> Table { Table { pages, way, source: FILE.source(), seen: Mutex::default() } }
fn fetched(span: &Span) -> Arc<[u8]> { span.bytes.clone().map(|i| i as u8).collect() }

fn run(pages: u64, way: Way, mut pick: Option<&mut dyn FnMut(usize) -> usize>, fail: Option<u64>) -> Result<(Batches, Counts), Broken> {
    let pick = pick.as_mut().map(|pick| &mut **pick as &mut dyn FnMut(usize) -> usize);
    let mut fetch = |name: Name<'_>, span: &Span| match fail == Some(span.bytes.start) || name != FILE {
        true => Err("lost".to_string()),
        false => Ok(fetched(span)),
    };
    let outcome = Serial::<Toy> { fetch: &mut fetch, pick, clock: &|| 0 }.run(&table(pages, way))?;
    let batches = outcome.batches.into_iter().map(|batch| match batch {
        Ok(batch) => Ok((batch.rows, *batch.value.downcast_ref::<u64>().unwrap())),
        Err(Failure::Format(error)) => Err(error),
        Err(other) => panic!("{other:?}"),
    }).collect();
    Ok((batches, outcome.counts))
}

fn expected(pages: u64) -> Batches {
    let dictionary: u64 = (0..8).sum();
    (0..pages).map(|p| Ok((Rows::all(p * PAGE..(p + 1) * PAGE), (dictionary + (8 + p * PAGE..8 + (p + 1) * PAGE).sum::<u64>()) * PAGE))).collect()
}

#[test]
fn one_dictionary_serves_every_page_in_any_order_of_landing() {
    let (batches, counts) = run(5, Way::Plain, None, None).unwrap();
    assert_eq!(batches, expected(5));
    let want = Counts { reads: 6, bytes: 8 + 5 * PAGE, recipes: 1 + 3 * 5, hits: 4, regions: 5, laid: 1 + 3 * 5, asked: 1 + 3 * 5 };
    assert_eq!(counts, want);
    let picks: [Box<dyn FnMut(usize) -> usize>; 3] = [Box::new(|_| 0), Box::new(|n| n - 1), Box::new(|n| n / 2)];
    for mut pick in picks {
        assert_eq!(run(5, Way::Plain, Some(&mut *pick), None).unwrap(), (expected(5), want.clone()));
    }
}

#[test]
fn overlapping_spans_are_read_once_and_more_runs_the_recipe_again() {
    let (batches, counts) = run(2, Way::LongDictionary, Some(&mut |n: usize| n - 1), None).unwrap();
    assert_eq!(batches, expected(2));
    // The dictionary asks for 4..12 after 0..8; the first page has 8..12 in flight or landed.
    assert_eq!((counts.reads, counts.bytes, counts.recipes), (3, 8 + 2 * PAGE, 2 + 3 * 2));
}

#[test]
fn a_cut_while_a_slot_is_unmade_tells_both_halves_when_it_is_made() {
    // The dictionary is asked once, before the first cut, and every page that comes of the cuts waits for it.
    let (batches, counts) = run(4, Way::CutEarly, Some(&mut |_| 0), None).unwrap();
    assert_eq!(batches, expected(4));
    assert_eq!((counts.reads, counts.recipes, counts.asked, counts.hits), (5, 1 + 3 * 4, 1 + 3 * 4, 4));
}

#[test]
fn a_key_leaves_with_its_last_scope_and_is_read_and_made_again() {
    // Each page holds the dictionary in a scope of its own, and the first has closed before the second enters.
    let (batches, counts) = run(2, Way::Private, None, None).unwrap();
    assert_eq!(batches, expected(2));
    assert_eq!((counts.reads, counts.bytes, counts.recipes), (2 + 2, 2 * 8 + 2 * PAGE, 2 + 1 + 3 * 2));
    // After the cut, the first page holds the dictionary and its own scope, the second its cell.
    let pages = table(2, Way::Private);
    let mut core = Stepped::<Toy, _, _>::start(&pages, || 0);
    let mut reads = vec![];
    assert!(core.turn(&mut reads).unwrap() && core.turn(&mut reads).unwrap());
    assert_eq!((core.held(), reads.len()), (Held { scopes: 3, keys: 5, values: 0, bytes: 0 }, 3));
}

#[test]
fn step_by_step_a_dropped_read_fails_its_region_and_nothing_is_held_at_the_end() {
    let pages = table(3, Way::Plain);
    let mut core = Stepped::<Toy, _, _>::start(&pages, || 0);
    let (mut reads, mut batches) = (vec![], vec![]);
    while !core.done() {
        let progress = core.turn(&mut reads).unwrap();
        batches.extend(std::iter::from_fn(|| core.next()));
        assert!(progress || !reads.is_empty() || core.done(), "{:?}", core.stuck());
        // The device lets go of the second page and lands the rest, last first.
        reads.retain(|read| read.span().bytes.start != 8 + PAGE);
        if let Some(read) = reads.pop() {
            assert_eq!(core.name(read.span().source), Some(FILE));
            let bytes = fetched(read.span());
            read.take(0).complete(Ok(bytes),1);
        }
    }
    let rows = |batch: &Result<_, _>| matches!(batch, Ok(_));
    assert_eq!(batches.iter().map(rows).collect::<Vec<_>>(), [true, false, true]);
    assert!(matches!(&batches[1], Err(Failure::Dropped(span)) if span.bytes == (8 + PAGE..8 + 2 * PAGE)));
    assert_eq!((core.held(), core.name(FILE.source())), (Held::default(), None));
    assert_eq!(core.counts().reads, 4);
}

#[test]
fn a_landing_settles_only_what_waits_on_that_very_read() {
    // Each page reads the dictionary for itself. The first page leaves while its read of the
    // dictionary is in flight, and the second asks for the same bytes anew.
    let pages = table(2, Way::Leave);
    let mut core = Stepped::<Toy, _, _>::start(&pages, || 0);
    let mut reads = vec![];
    assert!(core.turn(&mut reads).unwrap() && core.turn(&mut reads).unwrap());
    assert!(core.next().is_some_and(|batch| batch.is_ok_and(|b| b.rows.count() == 0)));
    let take = |reads: &mut Vec<Read<Toy>>, start: u64| reads.remove(reads.iter().position(|read| read.span().bytes.start == start).unwrap());
    let (late, own) = (take(&mut reads, 0), take(&mut reads, 8 + PAGE));
    let bytes = fetched(own.span());
    own.take(0).complete(Ok(bytes), 1);
    assert!(core.turn(&mut reads).unwrap());
    let again = take(&mut reads, 0);
    assert!(reads.is_empty() && again.span() == late.span() && again.ticket() != late.ticket());
    // The first read fails after its scope has left: nobody waits on it, and the read that the
    // second page waits on is still in flight.
    late.take(0).complete(Err("late".to_string()), 1);
    assert!(!core.turn(&mut reads).unwrap() && core.next().is_none());
    let bytes = fetched(again.span());
    again.take(0).complete(Ok(bytes), 1);
    assert!(core.turn(&mut reads).unwrap());
    let (rows, value) = expected(2).remove(1).unwrap();
    assert!(core.next().is_some_and(|batch| batch.is_ok_and(|batch| (batch.rows, *batch.value.downcast_ref::<u64>().unwrap()) == (rows, value))));
    assert_eq!((core.done(), core.held(), core.counts().reads), (true, Held::default(), 3));
}

#[test]
fn a_batch_leaves_as_it_was_closed_also_when_no_row_passed() {
    let (batches, _) = run(2, Way::NoRows, None, None).unwrap();
    let want: Batches = expected(2).into_iter().map(|batch| batch.map(|(_, value)| (Rows(vec![]), value))).collect();
    assert_eq!(batches, want);
}

#[test]
fn the_frontier_fails_a_region_itself_and_sees_how_a_shared_slot_stands() {
    let (batches, _) = run(3, Way::Fail, None, None).unwrap();
    let mut want = expected(3);
    want[1] = Err("no such column".to_string());
    want.truncate(2);
    assert_eq!(batches, want);
    // The first page finds the dictionary unasked. The others find it made if reads land at once
    // and asked if they land when nothing else can run. No scope 7 is held.
    for (mut pick, later) in [(None, Standing::Made), (Some(|_: usize| 0_usize), Standing::Asked)] {
        let pages = table(3, Way::Plain);
        let pick = pick.as_mut().map(|pick| pick as &mut dyn FnMut(usize) -> usize);
        Serial::<Toy> { fetch: &mut |_, span| Ok(fetched(span)), pick, clock: &|| 0 }.run(&pages).unwrap();
        let seen = pages.seen.lock().unwrap();
        assert_eq!(*seen, [(Some(Standing::Unasked), None), (Some(later), None), (Some(later), None)]);
    }
}

#[test]
fn a_failed_read_fails_the_regions_that_require_it_and_no_other() {
    let (batches, _) = run(3, Way::Plain, None, Some(8 + PAGE)).unwrap();
    let mut want = expected(3);
    want[1] = Err("lost".to_string());
    assert_eq!(batches, want);
    let (batches, _) = run(3, Way::Plain, None, Some(0)).unwrap();
    assert!(batches.iter().all(|batch| batch == &Err("lost".to_string())) && batches.len() == 3);
}

#[test]
fn each_broken_rule_ends_the_run_with_its_name() {
    for (way, rule) in [
        (Way::WaitIdle, "Wait with nothing unmade"),
        (Way::NeverClose, "a region is not closed and nothing is in flight"),
        (Way::TwoSelections, "a slot was asked under two selections"),
        (Way::KeyTwice, "one key is laid out in two scopes"),
        (Way::ScopeOutside, "a scope's rows must lie inside the region"),
        (Way::InputUnasked, "an input of an asked slot is not asked"),
        (Way::Unnamed, "a span names a source that no held scope brings"),
    ] {
        assert_eq!(run(3, way, None, None).map(|_| ()).unwrap_err().rule, rule, "{way:?}");
    }
}

mod driver;

#[test]
fn real_workers_hand_the_named_request_to_a_device() {
    for workers in [1,2,8,32] {
        let (out, bytes, recipes) = driver::run(&table(5,Way::Plain),workers,|name,span| {
            assert_eq!(name,FILE);
            Ok(fetched(span))
        });
        let got: Batches = out.into_iter().map(|b| {
            let b = b.unwrap();
            Ok((b.rows,*b.value.downcast_ref::<u64>().unwrap()))
        }).collect();
        assert_eq!(got,expected(5));
        assert_eq!((bytes,recipes),(8+5*PAGE,16));
    }
}

#[test]
fn serial_and_threaded_agree_on_more_cut_empty_and_failed_batches() {
    for (way,fail) in [(Way::LongDictionary,None),(Way::CutEarly,None),(Way::NoRows,None),
                       (Way::Plain,Some(8+PAGE)),(Way::Plain,Some(0))] {
        let (_,counts) = run(5,way,Some(&mut |n| n-1),fail).unwrap();
        for workers in [1,2,8,32] {
            let failed = Mutex::new(None);
            let (out,bytes,recipes) = driver::run(&table(5,way),workers,|name,span| {
                assert_eq!(name,FILE);
                if fail.is_some_and(|at| span.bytes.contains(&at)) {
                    *failed.lock().unwrap() = Some(span.bytes.start);
                    Err("lost".to_owned())
                } else { Ok(fetched(span)) }
            });
            let got: Batches = out.into_iter().map(|b| match b {
                Ok(b) => Ok((b.rows,*b.value.downcast_ref::<u64>().unwrap())),
                Err(Failure::Format(e)) => Err(e),
                Err(other) => panic!("{other:?}"),
            }).collect();
            // A joined read fails every member. Replay its first failed
            // member on Serial, where the ordered scan would stop.
            let first = failed.into_inner().unwrap();
            assert_eq!(first.is_some(),fail.is_some());
            let (mut expected,_) = run(5,way,Some(&mut |n| n-1),first).unwrap();
            if let Some(i) = expected.iter().position(Result::is_err) { expected.truncate(i+1); }
            assert_eq!(got,expected,"{way:?} {fail:?} w={workers}");
            if fail.is_some() {
                assert!((8..=counts.bytes).contains(&bytes));
                assert!(recipes <= counts.recipes);
            } else { assert_eq!((recipes,bytes),(counts.recipes,counts.bytes)); }
        }
    }
}

#[derive(Default)]
struct Pending(Vec<scandal_next_core::seam::Read<Toy>>);

// These two scripts depend on a particular order of arrivals. Wait for
// quiescence between them, just as Stepped does in the tests above.
#[test]
fn release_before_reentry_and_silent_device_drop() {
    for workers in [1,2,8,32] {
        for way in [Way::Private,Way::Plain] {
            let pages = if way==Way::Private { 2 } else { 3 };
            let (bank,device) = device::bank(1024,32);
            let scan = scandal_next_core::Scan::open(table(pages,way),bank.clone(),
                scandal_next_core::Config { workers,..Default::default() });
            let mut lanes = (0..workers).map(scandal_next_core::Worker::new).collect::<Vec<_>>();
            let mut disk = Pending::default();
            let mut dropped = None;
            let mut got = vec![];
            let mut bytes = 0;
            for _ in 0..32 {
                while lanes.iter_mut().any(|w| match scan.turn(w,&|| 0) {
                    scandal_next_core::Turned::Did => true,
                    _ => false,
                }) {
                    lanes.rotate_left(1);
                }
                disk.0.extend(device.take());
                scan.take_wakes(); // All lanes have already stepped to idle.
                while let std::task::Poll::Ready(Some(item)) = scan.next(1) {
                    got.push(match item {
                        Ok(b) => Ok((b.rows,*b.value.downcast_ref::<u64>().unwrap())),
                        Err(Failure::Dropped(span)) if Some(&span)==dropped.as_ref() => Err("lost".into()),
                        Err(e) => panic!("{e:?}"),
                    });
                }
                if scan.ended() { break; }
                if disk.0.is_empty() {
                    assert_ne!(scan.take_wakes(),0,"drain must wake an explorer");
                    continue;
                }
                let r = disk.0.remove(0);
                bytes += r.span().len();
                if way==Way::Plain && r.span().bytes.start==8+PAGE {
                    // The next page may have joined this physical read.
                    assert!(dropped.replace(r.span().clone()).is_none());
                    drop(r);
                }
                else { let data = fetched(r.span()); r.take(0).complete(Ok(data),1); }
            }
            let fail = (way==Way::Plain).then_some(8+PAGE);
            let (mut want,counts) = run(pages,way,None,fail).unwrap();
            if let Some(i) = want.iter().position(Result::is_err) { want.truncate(i+1); }
            assert_eq!(got,want);
            if fail.is_some() {
                assert!(scan.recipes() <= counts.recipes && bytes <= counts.bytes);
            } else { assert_eq!((scan.recipes(),bytes),(counts.recipes,counts.bytes)); }
            // Failure ends delivery before later issued reads return.
            assert_eq!(bank.lock().unwrap().drawn(),disk.0.iter().map(|r| r.span().len() as usize).sum::<usize>());
            drop(disk);
            assert_eq!(bank.lock().unwrap().drawn(),0);
        }
    }
}

/// A second scope, after yielding to the device, must see the first one's allocation.
struct Reuse;

impl Frontier<Toy> for Reuse {
    type Facts = u16;
    fn open(&self) -> (Range<u64>,u16) { (0..1,0) }
    fn split(&self, _: &Region, _: u16, _: u64) -> (u16,u16) { unreachable!() }
    fn next(&self, _: &Region, phase: &mut u16, _: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        let n = *phase;
        *phase += 1;
        let rows = Rows::all(0..1);
        match n {
            0 | 2 => {
                let node = Node::root(b"scratch").child(u32::from(n));
                Build::new(n,node.id(),0..1)
                    .slot(Work::Open(node.declare()),0..1,&[],&[Span::new(FILE.source(),n as u64..n as u64+1)],move |i| {
                        assert_eq!(i.scratch.capacity() != 0, n == 2);
                        i.scratch.reserve(16);
                        Ok(Step::Ready(Value::new(()),0))
                    }).enter()
            }
            1 | 3 => Ask::Slots(vec![(n-1,0,rows)]),
            _ => Ask::Close(rows,Some((2,0))),
        }
    }
}

#[test]
fn scratch_survives_scope_and_device_boundaries_on_each_worker() {
    for _ in 0..2 {
        let out = Serial::<Toy> { fetch: &mut |_,s| Ok(fetched(s)), pick: None, clock: &|| 0 }.run(&Reuse).unwrap();
        assert!(out.batches[0].is_ok());
        let (out,_,_) = driver::run(&Reuse,1,|_,s| Ok(fetched(s)));
        assert!(out[0].is_ok());
    }
}

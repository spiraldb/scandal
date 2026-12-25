//! The serial runner on a small table: one dictionary for all pages, a region for each page.
//! Each mistake a frontier can make against the rules of `Ask` ends the run with that rule.
#![allow(clippy::unwrap_used, clippy::panic, clippy::cast_possible_truncation)]

use std::ops::Range;
use std::sync::Arc;

use scandal_next_core::seam::serial::{Broken, Counts, Serial};
use scandal_next_core::seam::{
    Ask, Failure, Frontier, Input, Inputs, Kinds, Made, Node, Recipe, Region, Scope, Selection, SlotSpec, Source, Span, Step, Value, Work,
};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Toy;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Rows(Vec<Range<u64>>);

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(if rows.is_empty() { vec![] } else { vec![rows] }) }
    fn count(&self) -> u64 { self.0.iter().map(|r| r.end - r.start).sum() }
    fn first(&self, n: u64) -> Self { self.clip(&(0..self.0.first().map_or(0, |r| r.start) + n)) } // one run is enough here
    fn clip(&self, rows: &Range<u64>) -> Self {
        Self(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end)).filter(|r| !r.is_empty()).collect())
    }
    fn meets(&self, rows: &Range<u64>) -> bool { !self.clip(rows).0.is_empty() }
    fn and(&self, other: &Self) -> Self { Self(other.0.iter().flat_map(|r| self.clip(r).0).collect()) }
}

impl Kinds for Toy {
    type Selection = Rows;
    type Error = String;
    type Bytes = Arc<[u8]>;
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mistake { None, WaitIdle, NeverClose, TwoSelections, KeyTwice, ScopeOutside, InputUnasked, LongDictionary }

/// `pages` pages of `PAGE` rows and bytes; the dictionary is the eight bytes before them.
struct Table { pages: u64, mistake: Mistake, source: Source }
const PAGE: u64 = 4;

#[derive(Default, Clone)]
struct Facts { above: bool, laid: bool, asked: bool }

fn sum(bytes: &[Arc<[u8]>]) -> u64 { bytes.iter().flat_map(|b| b.iter()).map(|b| u64::from(*b)).sum() }
fn recipe(f: impl Fn(Inputs<'_, Toy>) -> Result<Step, String> + Send + Sync + 'static) -> Recipe<Toy> { Arc::new(f) }
fn number(inputs: &Inputs<'_, Toy>, i: usize) -> u64 { *inputs.values[i].unwrap().downcast_ref::<u64>().unwrap() }

impl Frontier<Toy> for Table {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) { (0..self.pages * PAGE, Facts::default()) }

    fn split(&self, _: &Region, facts: Facts, _: u64) -> (Facts, Facts) { (facts.clone(), facts) }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Toy>]) -> Ask<Toy> {
        let rows = region.rows.clone();
        let (root, all) = (Node::root(*b"table"), Rows::all(0..self.pages * PAGE));
        let dictionary = root.child(0);
        if !facts.above {
            facts.above = true;
            let long = self.mistake == Mistake::LongDictionary;
            let (source, outside) = (self.source.clone(), self.mistake == Mistake::ScopeOutside);
            let slots = vec![SlotSpec {
                work: Work::Cell(dictionary.declare()), rows: 0..1, inputs: vec![], spans: vec![Span::new(&self.source, 0..8)],
                recipe: recipe(move |inputs| match long && inputs.bytes.len() == 1 {
                    true => Ok(Step::More(vec![Span::new(&source, 4..12)])),
                    false => Ok(Step::Ready(Value::new(sum(&inputs.bytes[..1])), 8)),
                }),
            }];
            let rows = if outside { 0..rows.end + 1 } else { rows };
            return Ask::Enter(Scope { at: 1, node: dictionary.id().clone(), rows, slots });
        }
        if rows.end - rows.start > PAGE { return Ask::Cut(rows.start + PAGE); }
        let page = root.child(1).child(u32::try_from(rows.start / PAGE).unwrap());
        // With the mistake every page claims the first page's leaf: one key in two scopes.
        let leaf = if self.mistake == Mistake::KeyTwice { root.child(1).child(0) } else { page };
        if !facts.laid {
            facts.laid = true;
            let leaf_rows = if self.mistake == Mistake::KeyTwice { 0..PAGE } else { rows.clone() };
            let (open, input) = (leaf.declare(), |slot| Input { scope: 2, slot, required: true });
            let slots = vec![
                SlotSpec {
                    work: Work::Open(open.clone()), rows: leaf_rows.clone(), inputs: vec![Input { scope: 1, slot: 0, required: true }],
                    spans: vec![Span::new(&self.source, 8 + rows.start..8 + rows.end)],
                    recipe: recipe(|inputs| Ok(Step::Ready(Value::new(number(&inputs, 0) + sum(&inputs.bytes)), 4))),
                },
                SlotSpec {
                    work: Work::Decode(open), rows: leaf_rows, inputs: vec![input(0)], spans: vec![],
                    recipe: recipe(|inputs| Ok(Step::Ready(Value::new(number(&inputs, 0) * inputs.under.count()), 4))),
                },
                SlotSpec {
                    work: Work::Emit, rows: rows.clone(), inputs: vec![input(1)], spans: vec![],
                    recipe: recipe(|inputs| Ok(Step::Ready(Value::new(number(&inputs, 0)), 4))),
                },
            ];
            return Ask::Enter(Scope { at: 2, node: leaf.id().clone(), rows, slots });
        }
        let here = Rows::all(rows.clone());
        if !facts.asked {
            facts.asked = true;
            return match self.mistake {
                Mistake::WaitIdle => Ask::Wait,
                Mistake::NeverClose => Ask::Slots(vec![]),
                Mistake::InputUnasked => Ask::Slots(vec![(2, 0, here)]),
                Mistake::TwoSelections if rows.start > 0 => Ask::Slots(vec![(1, 0, here)]),
                Mistake::KeyTwice => Ask::Slots(vec![(1, 0, all), (2, 0, Rows::all(0..PAGE)), (2, 1, here.clone()), (2, 2, here)]),
                _ => Ask::Slots(vec![(1, 0, all), (2, 0, here.clone()), (2, 1, here.clone()), (2, 2, here)]),
            };
        }
        match made.iter().any(|m| (m.scope, m.slot) == (2, 2)) {
            true => Ask::Close(here, Some((2, 2))),
            false => Ask::Wait,
        }
    }
}

type Batches = Vec<Result<(Rows, u64), String>>;

fn run(pages: u64, mistake: Mistake, mut pick: Option<&mut dyn FnMut(usize) -> usize>, fail: Option<u64>) -> Result<(Batches, Counts), Broken> {
    let pick = pick.as_mut().map(|pick| &mut **pick as &mut dyn FnMut(usize) -> usize);
    let table = Table { pages, mistake, source: Source::new(*b"file", *b"v1") };
    let mut fetch = |span: &Span| match fail == Some(span.bytes.start) {
        true => Err("lost".to_string()),
        false => Ok(span.bytes.clone().map(|i| i as u8).collect::<Arc<[u8]>>()),
    };
    let outcome = Serial::<Toy> { fetch: &mut fetch, pick, clock: &|| 0 }.run(&table)?;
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
    let (batches, counts) = run(5, Mistake::None, None, None).unwrap();
    assert_eq!(batches, expected(5));
    let want = Counts { reads: 6, bytes: 8 + 5 * PAGE, recipes: 1 + 3 * 5, hits: 4, regions: 5, laid: 1 + 3 * 5, asked: 1 + 3 * 5 };
    assert_eq!(counts, want);
    let picks: [Box<dyn FnMut(usize) -> usize>; 3] = [Box::new(|_| 0), Box::new(|n| n - 1), Box::new(|n| n / 2)];
    for mut pick in picks {
        assert_eq!(run(5, Mistake::None, Some(&mut *pick), None).unwrap(), (expected(5), want.clone()));
    }
}

#[test]
fn overlapping_spans_are_read_once_and_more_runs_the_recipe_again() {
    let (batches, counts) = run(2, Mistake::LongDictionary, Some(&mut |n: usize| n - 1), None).unwrap();
    assert_eq!(batches, expected(2));
    // The dictionary asks for 4..12 after 0..8; the first page has 8..12 in flight or landed.
    assert_eq!((counts.reads, counts.bytes, counts.recipes), (3, 8 + 2 * PAGE, 2 + 3 * 2));
}

#[test]
fn a_failed_read_fails_the_regions_that_require_it_and_no_other() {
    let (batches, _) = run(3, Mistake::None, None, Some(8 + PAGE)).unwrap();
    let mut want = expected(3);
    want[1] = Err("lost".to_string());
    assert_eq!(batches, want);
    let (batches, _) = run(3, Mistake::None, None, Some(0)).unwrap();
    assert!(batches.iter().all(|batch| batch == &Err("lost".to_string())) && batches.len() == 3);
}

#[test]
fn each_broken_rule_ends_the_run_with_its_name() {
    for (mistake, rule) in [
        (Mistake::WaitIdle, "Wait with nothing unmade"),
        (Mistake::NeverClose, "a region is not closed and nothing is in flight"),
        (Mistake::TwoSelections, "a slot was asked under two selections"),
        (Mistake::KeyTwice, "one key is laid out in two scopes"),
        (Mistake::ScopeOutside, "a scope's rows must lie inside the region"),
        (Mistake::InputUnasked, "an input of an asked slot is not asked"),
    ] {
        assert_eq!(run(3, mistake, None, None).map(|_| ()).unwrap_err().rule, rule, "{mistake:?}");
    }
}

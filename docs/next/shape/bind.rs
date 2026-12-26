//! Shadow one activated fragment. Factor the serial layout into a relative
//! program and the occurrence data that placement and coverage supply.
use super::*;
use std::cell::RefCell;
use scandal_next_core::seam::{ExprId,Generation,Key,NodeId};

#[derive(PartialEq)]
enum Route {
    Cell(usize),
    Open(usize),
    Decode(usize),
    Narrow(usize),
    Eval(usize,ExprId),
    Emit,
}

#[derive(PartialEq)]
struct StepSpec {
    route: Route,
    evidence: bool,
    // Delta from this scope, slot within the referenced scope.
    edges: Vec<(i32,u32,bool)>,
    bytes: Range<usize>,
}

#[derive(Default,PartialEq)]
struct Fragment {
    steps: Vec<StepSpec>,
    inputs: usize,
}

thread_local! {
    static PROGRAMS: RefCell<Vec<Fragment>> = const { RefCell::new(Vec::new()) };
}

#[derive(Default)]
struct Parameters<'a> {
    declarations: Vec<Decl>,
    evaluations: Vec<(NodeId,Generation)>,
    reaches: Vec<&'a Range<u64>>,
    spans: Vec<Span>,
}

struct Binding {
    id: Id,
    key: Key<Engine>,
    reach: Range<u64>,
    evidence: bool,
    inputs: Range<usize>,
    bytes: Range<usize>,
}

struct Bound {
    slots: Vec<Binding>,
    inputs: Vec<Input>,
    spans: Vec<Span>,
}

impl Fragment {
    #[inline(never)]
    fn fill_slots(&self, at:u16, args:&Parameters<'_>, rows:&[(Range<u64>,Rows)]) -> Bound {
        let mut slots = Vec::with_capacity(self.steps.len());
        let mut inputs = Vec::with_capacity(self.inputs);
        let mut spans = Vec::with_capacity(args.spans.len());
        for (i,step) in self.steps.iter().enumerate() {
            let work = match step.route {
                Route::Cell(j) => Work::Cell(args.declarations[j]),
                Route::Open(j) => Work::Open(args.declarations[j]),
                Route::Decode(j) => Work::Decode(args.declarations[j]),
                Route::Narrow(j) => Work::Narrow(args.declarations[j]),
                Route::Eval(j,expr) => {
                    let (node,generation) = args.evaluations[j];
                    Work::Eval(node,expr,generation)
                }
                Route::Emit => Work::Emit,
            };
            let start = inputs.len();
            for &(offset,slot,required) in &step.edges {
                inputs.push(Input { scope:(i32::from(at)+offset).try_into().unwrap(),slot,required });
            }
            spans.extend_from_slice(&args.spans[step.bytes.clone()]);
            let (range,under) = &rows[i];
            slots.push(Binding {
                id:(at,i.try_into().unwrap()),
                key:Key { work,rows:range.clone(),under:under.clone() },
                reach:args.reaches[i].clone(), evidence:step.evidence,
                inputs:start..inputs.len(), bytes:step.bytes.clone(),
            });
        }
        Bound { slots,inputs,spans }
    }
}

#[inline(never)]
fn retire_slots(bound:Bound) { drop(bound) }

pub(super) fn verify(layout:&ScopeLayout, rows:&[(Range<u64>,Rows)], pending:&[(u16,u32,Rows)]) {
    let mut args = Parameters::default();
    let mut shape = Fragment::default();
    for i in 0..layout.len() {
        let slot = layout.get(i as u32).unwrap();
        let mut declare = |decl| {
            let j = args.declarations.len();
            args.declarations.push(decl);
            j
        };
        let route = match slot.work {
            Work::Cell(d) => Route::Cell(declare(d)),
            Work::Open(d) => Route::Open(declare(d)),
            Work::Decode(d) => Route::Decode(declare(d)),
            Work::Narrow(d) => Route::Narrow(declare(d)),
            Work::Eval(n,e,g) => {
                args.evaluations.push((n,g));
                Route::Eval(args.evaluations.len()-1,e)
            }
            Work::Emit => Route::Emit,
        };
        args.reaches.push(slot.reach);
        let first = args.spans.len();
        args.spans.extend_from_slice(slot.spans);
        shape.inputs += slot.inputs.len();
        shape.steps.push(StepSpec {
            route, evidence:slot.evidence, bytes:first..args.spans.len(),
            edges:slot.inputs.iter().map(|a| (i32::from(a.scope)-i32::from(layout.at()),a.slot,a.required)).collect(),
        });
    }

    PROGRAMS.with_borrow_mut(|cache| {
        let j = cache.iter().position(|p| *p == shape).unwrap_or_else(|| {
            cache.push(shape);
            cache.len()-1
        });
        let bound = cache[j].fill_slots(layout.at(),&args,rows);
        assert_eq!(bound.slots.len(),layout.len());
        for (i,b) in bound.slots.iter().enumerate() {
            let slot = layout.get(i as u32).unwrap();
            assert_eq!(b.id,(layout.at(),i as u32));
            let (_,_,under) = pending.iter().find(|&&(s,k,_)| (s,k)==b.id).unwrap();
            assert_eq!(b.key,Key { work:slot.work, rows:slot.rows.clone(), under:under.clone() });
            assert_eq!(&b.reach,slot.reach);
            assert_eq!(b.evidence,slot.evidence);
            assert_eq!(&bound.inputs[b.inputs.clone()],slot.inputs);
            assert_eq!(&bound.spans[b.bytes.clone()],slot.spans);
        }
        retire_slots(bound);
    });
}

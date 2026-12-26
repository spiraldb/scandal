//! A script is a sequence of frontier answers, with a continuation for each half of a cut.
use super::*;
use Plant::*;
use scandal_next_core::seam::{Standing, Standings, Input, Inputs, Layout, Name, Node, Recipes, Source, Step, Value, Work};
use std::collections::VecDeque;

pub(super) type Id = (u16, u32);
type Recipe = Box<dyn Fn(Inputs<'_, Test>) -> Result<Step, u32> + Send + Sync>;
pub(super) struct Slot {
    work: Work, rows: Range<u64>, inputs: Vec<Input>, pub(super) spans: Vec<Extent>, recipe: Recipe,
}
struct Book(Vec<Recipe>);
impl Recipes<Test> for Book {
    fn run(&self, i: u32, args: Inputs<'_, Test>) -> Result<Step, u32> { self.0[i as usize](args) }
}
#[derive(Default)]
pub(super) struct Facts(VecDeque<Action>);
enum Action { Say(Ask<Test>), Await(Id), Fork(u64, Facts, Facts) }

pub(super) struct Script { pub fault: Plant, pub trial: Trial, pub seed: u64, pub trace: Trace }

impl Frontier<Test> for Script {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) {
        let mut facts = Facts::new();
        let n = self.plan(&mut facts);
        (0..n, facts)
    }

    fn split(&self, _: &Region, mut facts: Facts, _: u64) -> (Facts, Facts) {
        let Some(Action::Fork(_, left, right)) = facts.0.pop_front() else { unreachable!() };
        (left, right)
    }

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Test>], view: &dyn Standings) -> Ask<Test> {
        if self.trial == Observe && !matches!(facts.0.front(), Some(Action::Say(Ask::Enter(scope))) if scope.layout().at() == 0) {
            let status = match self.fault {
                FalseMade => Some(Standing::Made),
                Missing => None,
                Stale if region.rows.start > 0 => Some(Standing::Unasked),
                Stale if !made.is_empty() => Some(Standing::Asked),
                _ => view.standing(0, 0),
            };
            // Each half can see the shared page even before it subscribes.
            // Only the recipe can produce its value, and this scope still pins it.
            let mut log = self.trace.lock().unwrap();
            log.probes += 1;
            log.invalid_standing |= status.is_none() || status == Some(Standing::Made) && log.made_at.is_empty();
        }
        facts.0.retain(|a| !matches!(a, Action::Await(id) if made.iter().any(|m| *id == (m.scope, m.slot))));
        match facts.0.front().unwrap() {
            Action::Await(_) => Ask::Wait,
            Action::Fork(at, ..) => Ask::Cut(*at),
            Action::Say(_) => {
                let Some(Action::Say(ask)) = facts.0.pop_front() else { unreachable!() };
                self.observe(region, &ask);
                ask
            }
        }
    }
}

pub(super) fn root() -> Node { Node::root(b"table/1") }
pub(super) type Extent = (u32, Range<u64>);
pub(super) fn ready(n: u64) -> Result<Step, u32> { Ok(Step::Ready(Value::new(n), 0)) }

pub(super) fn slot(work: Work, rows: Range<u64>, inputs: &[Id], spans: Vec<Extent>,
    recipe: impl Fn(Inputs<'_, Test>) -> Result<Step, u32> + Send + Sync + 'static) -> Slot {
    Slot { work, rows, inputs: inputs.iter().map(|&(scope, slot)| Input { scope, slot, required: true }).collect(),
        spans, recipe: Box::new(recipe) }
}

fn read(node: &Node, v: u32) -> Slot {
    slot(Work::Cell(node.declare()), 0..1, &[], vec![(v, 0..8)], |_| ready(1))
}

impl Facts {
    pub fn new() -> Self { Self::default() }
    pub fn append(&mut self, mut other: Self) { self.0.append(&mut other.0); }
    pub fn say(&mut self, ask: Ask<Test>) {
        if let Ask::Slots(mut slots) = ask {
            if let Some(Action::Say(Ask::Slots(last))) = self.0.back_mut() { last.append(&mut slots); }
            else { self.0.push_back(Action::Say(Ask::Slots(slots))); }
        } else { self.0.push_back(Action::Say(ask)); }
    }
    pub fn enter(&mut self, at: u16, node: &Node, rows: Range<u64>, slots: Vec<Slot>) {
        let mut layout = Layout::new(at, node.id(), rows);
        let mut book = Book(vec![]);
        for s in slots {
            let spans: Vec<_> = s.spans.into_iter().map(|(v, bytes)| {
                let source = layout.source(Name { object: b"file", revision: &v.to_le_bytes() });
                Span::new(source, bytes)
            }).collect();
            layout.slot(s.work, s.rows, &s.inputs, &spans);
            book.0.push(s.recipe);
        }
        self.say(Ask::Enter(layout.with(Box::new(book))));
    }
    pub fn ask(&mut self, scope: u16, slots: Range<u32>) {
        self.say(Ask::Slots(slots.map(|i| (scope, i, Rows::all(0..1))).collect()));
    }
    // The last slot consumes the others. Ask the whole wave, then close with its result.
    pub fn batch(&mut self, at: u16, node: &Node, rows: Range<u64>, slots: Vec<Slot>) {
        let n = slots.len() as u32;
        self.enter(at, node, rows.clone(), slots);
        self.ask(at, 0..n);
        self.finish((at, n-1), rows);
    }
    pub fn gate(&mut self, at: u16, slot: u32) { self.ask(at, slot..slot+1); self.wait((at, slot)); }
    pub fn wait(&mut self, id: Id) { self.0.push_back(Action::Await(id)); }
    pub fn finish(&mut self, id: Id, rows: Range<u64>) {
        self.wait(id);
        self.say(Ask::Close(Rows::all(rows.clone()), (!rows.is_empty()).then_some(id)));
    }
    pub fn fork(at: u64, a: Facts, b: Facts) -> Self { Self([Action::Fork(at, a, b)].into()) }
    pub fn cut(&mut self, at: u64, a: Facts, b: Facts) { self.0.push_back(Action::Fork(at, a, b)); }
}

impl Script {
    pub(super) fn collect(&self, rows: Range<u64>, ids: &[Id]) -> Slot {
        let trace = self.trace.clone();
        slot(Work::Emit, rows, ids, vec![], move |args| {
            trace.lock().unwrap().given.extend(args.values.iter().flatten().map(|v| *v.downcast_ref::<u64>().unwrap()));
            ready(0)
        })
    }

    fn counted(&self, work: Work, rows: Range<u64>, spans: Vec<Extent>, n: u64) -> Slot {
        let trace = self.trace.clone();
        let weight = if matches!(self.trial, Unaided) && matches!(work, Work::Cell(_)) { 8 } else { 0 };
        slot(work, rows, &[], spans, move |_| {
            let mut log = trace.lock().unwrap();
            let landed = log.landed;
            log.made_at.push(landed);
            Ok(Step::Ready(Value::new(n), weight))
        })
    }

    fn plan(&self, f: &mut Facts) -> u64 {
        let (n, cut) = shape(self.seed);
        let node = root();
        let trace = self.trace.clone();
        let (mut a, mut b) = (Facts::new(), Facts::new());
        match self.trial {
            Fail => {
                // The head waits for bytes while a later failure and a suffix queue up.
                a.batch(0, &node.child(0), 0..cut, vec![read(&node, 1)]);
                b.batch(1, &node.child(1), cut..n, vec![read(&node, 2)]);
                let mut bad = Facts::new();
                bad.enter(2, &node.child(2), n..n+1, vec![read(&node, 3)]);
                bad.gate(2, 0);
                bad.say(Ask::Fail(n as u32));
                let mut tail = Facts::new();
                tail.batch(3, &node.child(3), n+1..n+2, vec![self.collect(n+1..n+2, &[])]);
                f.cut(n, Facts::fork(cut, a, b), Facts::fork(n+1, bad, tail));
                return n+2;
            }
            Stuck => {
                if self.seed & 32 != 0 { f.enter(0, &node, 0..1, vec![read(&node, 1)]); f.gate(0, 0); }
                f.say(Ask::Wait);
                return 1;
            }
            Collision | Repeat(_) | Equal | Shrink(_) => {
                let decl = node.declare();
                let end = if matches!(self.trial, Shrink(_)) { n } else { 1 };
                let mut under = Rows::all(0..end);
                let mut slots = if let Shrink(cause) = self.trial {
                    under = Rows::bits(mask(cause, n, cut));
                    let stale = self.fault == StaleDeletes && cause == Cause::Deletes;
                    [false, stale].map(|old| slot(Work::Decode(decl), 0..n, &[], vec![], move |args| {
                        ready(if old { (1 << n) - 1 } else { args.under.mask() })
                    })).into()
                } else if self.trial == Equal {
                    under = Rows::all(0..n).clip(&(cut..n));
                    let mut slots = vec![self.counted(Work::Decode(decl), 0..n, vec![], n)];
                    if self.fault == Identity { slots.push(self.counted(Work::Decode(node.declare()), 0..n, vec![], n)); }
                    slots
                } else {
                    let mut slots = vec![self.counted(Work::Cell(decl), 0..1, vec![], n)];
                    if self.trial == Collision { slots.push(self.counted(Work::Cell(node.declare()), 0..1, vec![], n+1)); }
                    slots
                };
                let out = slots.len() as u32;
                let mut inputs = [(0, 0), (0, out - 1)];
                if self.fault == WrongKey { inputs.reverse(); }
                slots.push(self.collect(0..end, &inputs));
                f.enter(0, &node, 0..end, slots);
                let first = if matches!(self.trial, Equal) { Rows::from_rows(cut..n) } else { Rows::all(0..end) };
                f.say(Ask::Slots(vec![(0, 0, first)]));
                if matches!(self.trial, Repeat(true)) { f.wait((0, 0)); }
                let rows = if end == 1 { Rows::all(0..1) } else { under.clone() };
                f.say(Ask::Slots(vec![(0, out - 1, under), (0, out, rows.clone())]));
                f.wait((0, out));
                f.say(Ask::Close(rows, Some((0, out))));
                return end;
            }
            Observe | Page(_) | Twice | Unaided => {
                // A lazy visit creates fresh recipes too. Only the declaration path survives.
                let visit = || {
                    let child = root().child(0);
                    let mut slots = vec![self.counted(Work::Open(child.declare()), 0..n, vec![(1, 0..8)], n)];
                    if !matches!(self.trial, Observe | Page(_)) {
                        slots.push(self.counted(Work::Cell(child.declare()), 0..n, vec![], n + 1));
                    }
                    (child, slots)
                };
                let (owner, mut slots) = visit();
                let works: Vec<_> = slots.iter().map(|s| s.work).collect();
                if self.trial == Twice { trace.lock().unwrap().declarations = works.clone(); }
                let pending = self.trial == Page(When::During) || self.trial == Observe && self.seed % 2 == 1;
                if pending { slots.push(read(&owner, 2)); }
                f.enter(0, &owner, 0..n, slots);
                match self.trial {
                    Page(When::After) => f.gate(0, 0),
                    _ if pending => { f.ask(0, 0..2); f.wait((0, 1)); }
                    _ => {}
                }
                for (i, rows, half) in [(1, 0..cut, &mut a), (2, cut..n, &mut b)] {
                    let (child, rebuilt) = visit();
                    assert!(rebuilt.iter().map(|s| s.work).eq(works.iter().copied()));
                    let mut inputs: Vec<_> = (0..child.declared()).map(|j| (0, j)).collect();
                    let mut local = vec![];
                    if i == 2 && (self.fault == PrivatePage || self.fault == PrivateCell && inputs.len() > 1
                        || self.fault == LostHandle && self.trial == Page(When::After)) {
                        let j = usize::from(self.fault == PrivateCell);
                        let mut copy = rebuilt.into_iter().nth(j).unwrap();
                        copy.rows = rows.clone();
                        inputs[j] = (i, 0);
                        local.push(copy);
                    }
                    local.push(self.collect(rows.clone(), &inputs));
                    if pending { half.wait((0, 0)); }
                    let emit = local.len() as u32 - 1;
                    half.enter(i, &child.child(u32::from(i)-1), rows.clone(), local);
                    if !pending { half.ask(0, 0..child.declared()); }
                    half.ask(i, 0..emit+1);
                    half.finish((i, emit), rows);
                }
                f.cut(cut, a, b);
                if self.trial == Unaided {
                    let group = std::mem::take(f);
                    let mut last = Facts::new();
                    last.enter(3, &node.child(3), n..n+1, vec![read(&node.child(3), 9)]);
                    last.ask(3, 0..1);
                    last.finish((3, 0), n..n);
                    f.cut(n, group, last);
                    return n + 1;
                }
                return n;
            }
            Join(k) | JoinTiming(k) | Dictionary(k) => {
                let mut spans: Vec<_> = (0..k as u32).map(|v| (v, 0..8)).collect();
                let mut slots = vec![];
                let dict = matches!(self.trial, Dictionary(_));
                if dict {
                    slots.push(self.counted(Work::Open(node.child(1).declare()), 0..1, vec![spans.remove(0)], 1));
                }
                if self.fault == EarlyJoin && matches!(self.trial, JoinTiming(_)) {
                    let last = *self.trial.order(self.seed).last().unwrap();
                    slots.push(read(&node, last));
                    spans.remove(last as usize);
                }
                slots.push(if dict { slot(Work::Emit, 0..1, &[(0, 0)], spans, |_| ready(1)) }
                    else { self.counted(Work::Emit, 0..1, spans, 1) });
                f.batch(0, &node, 0..1, slots);
                return 1;
            }
            Divide(workers) => {
                let (n, cut) = (n << 18, cut << 18);
                let piece = |f: &mut Facts, i, rows: Range<u64>| {
                    let log = trace.clone();
                    let slot = slot(Work::Emit, rows.clone(), &[], vec![], move |args| {
                        log.lock().unwrap().parts.push((args.rows.start, args.rows.end - args.rows.start));
                        ready(1)
                    });
                    f.batch(i, &node.child(i as u32), rows, vec![slot]);
                };
                if workers > 1 {
                    piece(&mut a, 0, 0..cut);
                    piece(&mut b, 1, cut..n);
                    f.cut(cut, a, b);
                } else { piece(f, 0, 0..n); }
                return n;
            }
            Positions | Projection => return self.selection(f),
            Expression(_) | Remake(_) => return self.values(f),
            RoundTrip | Rate(_) => {
                if let Rate(b) = self.trial {
                    let slots = samples(b).into_iter().enumerate().map(|(i, (size, _))|
                        slot(Work::Cell(node.declare()), 0..1, &[], vec![(i as u32, 0..size)], |_| ready(1))
                    ).collect();
                    f.enter(0, &node, 0..1, slots);
                    for i in 0..3 { f.gate(0, i); }
                }
                f.say(Ask::Close(Rows::all(0..0), None));
                return 1;
            }
            Last(empty) => {
                f.enter(0, &node, 0..1, vec![self.counted(Work::Emit, 0..1, vec![(1, 0..8)], 1), read(&node, 2)]);
                f.ask(0, 0..2);
                f.wait((0, 0));
                f.say(Ask::Close(Rows::all(0..u64::from(!empty)), Some((0, 0))));
                return 1;
            }
            FailedCharge | Failure(ErrorAt::Required | ErrorAt::Optional) => {
                let mut slots = vec![read(&node, 2)];
                if !matches!(self.trial, FailedCharge) {
                    let optional = matches!(self.trial, Failure(ErrorAt::Optional));
                    let spans = if optional { vec![] } else { vec![(1, 0..8)] };
                    let mut user = slot(Work::Emit, 0..1, &[(0, 0)], spans, |args| {
                        if args.bytes.is_empty() && args.values[0].is_none() {
                            Ok(Step::More(vec![Span::new(Source::new(b"file", &1u32.to_le_bytes()), 0..8)]))
                        } else { ready(1) }
                    });
                    user.inputs[0].required = !optional || self.fault == FatalAdvice;
                    slots.push(user);
                }
                let count = slots.len() as u32;
                // Bring the fallback name without asking for its bytes before More.
                if self.trial == Failure(ErrorAt::Optional) { slots.push(read(&node, 1)); }
                f.enter(0, &node, 0..1, slots);
                f.ask(0, 0..count);
                f.finish((0, count - 1), 0..1);
                return 1;
            }
            Failure(ErrorAt::BeyondLimit) | Big => {
                for (i, half) in [(0, &mut a), (1, &mut b)] {
                    let rows = i..i + 1;
                    let (size, weight) = if self.trial == Big { (n, n as usize) } else { (8, 0) };
                    let emit = slot(Work::Emit, rows.clone(), &[], vec![(i as u32 + 1, 0..size)],
                        move |_| Ok(Step::Ready(Value::new(super::reference::Weight(weight)), weight)));
                    half.batch(i as u16, &node.child(i as u32), rows, vec![emit]);
                }
            }
            Retry(on) => {
                f.enter(0, &node, 0..2, vec![read(&node, 1), slot(Work::Cell(node.declare()), 0..1,
                    &[], vec![(9, 0..1)], |_| ready(1))]);
                a.gate(0, 1);
                match on {
                    RetryOn::NewAsker => { a.ask(0, 0..1); a.finish((0, 0), 0..1); }
                    RetryOn::Memory => a.say(Ask::Close(Rows::all(0..1), Some((0, 1)))),
                    RetryOn::Head => a.say(Ask::Close(Rows::all(0..0), None)),
                }
                b.ask(0, 0..1);
                b.finish((0, 0), if matches!(on, RetryOn::Head) { 1..2 } else { 1..1 });
            }
            Close(_) | Abandon => {
                let reject = slot(Work::Cell(node.declare()), 0..1, &[], vec![(1, 0..8)], move |_| {
                    trace.lock().unwrap().closed.push(0);
                    ready(0)
                });
                if self.trial == Abandon { f.enter(0, &node, 0..2, vec![reject, read(&node, 2)]); }
                else { a.enter(0, &node.child(0), 0..1, vec![reject, read(&node, 2)]); }
                a.ask(0, 0..2);
                a.finish((0, 0), 0..0);
                b.enter(1, &node.child(1), 1..2, vec![read(&node, 3)]);
                if matches!(self.trial, Abandon) {
                    b.gate(1, 0);
                    let parser = slot(Work::Cell(node.declare()), 1..2, &[], vec![(2, 0..8)], move |_| ready(n));
                    b.batch(2, &node.child(2), 1..2, vec![parser, self.collect(1..2, &[(2, 0)])]);
                } else { b.ask(1, 0..1); b.finish((1, 0), 1..2); }
            }
            Overlap(when) => {
                let ranges = ranges(self.seed);
                for (i, half, asks) in [(0, &mut a, &ranges[..1]), (1, &mut b, &ranges[1..])] {
                    let log = trace.clone();
                    let rows = i as u64..i as u64 + 1;
                    let mut slots = vec![slot(Work::Emit, rows.clone(), &[], asks.to_vec(), move |args| {
                        let mut log = log.lock().unwrap();
                        log.slices.resize(3, vec![]);
                        for (j, bytes) in args.bytes.iter().enumerate() { log.slices[i + j] = bytes.to_vec(); }
                        ready(1)
                    })];
                    let gate = i == 1 && !matches!(when, When::Before);
                    if gate { slots.push(read(&node, 9)); }
                    f.enter(i as u16, &node.child(i as u32), 0..2, slots);
                    if gate { half.gate(1, 1); }
                    half.ask(i as u16, 0..1);
                    half.finish((i as u16, 0), rows);
                }
            }
            Pressure | Leave(_) => {
                let weight = |bytes| slot(Work::Cell(node.declare()), 0..1, &[], vec![],
                    move |_| Ok(Step::Ready(Value::new(n), bytes)));
                let pressure = matches!(self.trial, Pressure);
                let end = if self.trial == Leave(false) { 1 } else { 2 };
                f.enter(0, &node, 0..end, vec![weight(8)]);
                if pressure { f.enter(1, &node.child(0), 0..1, vec![weight(4)]); }
                f.ask(0, 0..1);
                if pressure { f.gate(1, 0); }
                f.wait((0, 0));
                if pressure { a.say(Ask::Close(Rows::all(0..0), None)); }
                else { a.batch(1, &node.child(0), 0..1, vec![self.collect(0..1, &[(0, 0)])]); }
                let mut tail = if end == 2 { self.collect(1..2, &[(0, 0)]) } else { read(&node, 2) };
                if end == 2 { tail.spans.push((1, 0..4)); }
                b.enter(2, &node.child(1), 1..2, vec![tail]);
                if end == 2 { b.ask(0, 0..1); }
                b.ask(2, 0..1);
                b.finish((2, 0), 1..if pressure { 2 } else { 1 });
            }
        }
        f.cut(1, a, b);
        2
    }
}

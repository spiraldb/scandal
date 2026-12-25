//! A script is a sequence of frontier answers, with a continuation for each half of a cut.
use super::*;
use scandal_next_core::seam::{Input, Inputs, Node, Scope, SlotSpec, Source, Step, Value, Work};
use std::collections::VecDeque;

pub(super) type Id = (u16, u32);
pub(super) type Slot = SlotSpec<Test>;
#[derive(Default)]
pub(super) struct Facts(VecDeque<Action>);
enum Action {
    Say(Ask<Test>),
    Await(Id),
    Fork(u64, Facts, Facts),
}

pub(super) struct Script {
    pub trial: Trial,
    pub seed: u64,
    pub trace: Trace,
}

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

    fn next(&self, region: &Region, facts: &mut Facts, made: &[Made<'_, Test>]) -> Ask<Test> {
        for m in made {
            facts.0.retain(|a| !matches!(a, Action::Await(id) if *id == (m.scope, m.slot)));
        }
        match facts.0.front().unwrap() {
            Action::Await(_) => Ask::Wait,
            Action::Fork(at, ..) => Ask::Cut(*at),
            Action::Say(_) => {
                let Some(Action::Say(ask)) = facts.0.pop_front() else { unreachable!() };
                if region.rows.start == 1 && matches!(ask, Ask::Enter(_)) && matches!(self.trial, Leave(_) | Pressure | Remake(_)) {
                    self.trace.lock().unwrap().sample = true;
                }
                ask
            }
        }
    }
}

pub(super) fn root() -> Node { Node::root(&b"table/1"[..]) }
pub(super) fn span(v: u32, bytes: Range<u64>) -> Span {
    Span::new(&Source::new(&b"file"[..], &v.to_le_bytes()[..]), bytes)
}
pub(super) fn ready(n: u64) -> Result<Step, u32> { Ok(Step::Ready(Value::new(n), 0)) }

pub(super) fn slot(work: Work, rows: Range<u64>, inputs: &[Id], spans: Vec<Span>,
    recipe: impl Fn(Inputs<'_, Test>) -> Result<Step, u32> + Send + Sync + 'static) -> Slot {
    Slot { work, rows, inputs: inputs.iter().map(|&(scope, slot)| Input { scope, slot, required: true }).collect(),
        spans, recipe: Arc::new(recipe) }
}

fn read(node: &Node, v: u32) -> Slot {
    slot(Work::Cell(node.declare()), 0..1, &[], vec![span(v, 0..8)], |_| ready(1))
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
        self.say(Ask::Enter(Scope { at, node: node.id().clone(), rows, slots }));
    }
    pub fn ask(&mut self, scope: u16, slots: Range<u32>) {
        self.say(Ask::Slots(slots.map(|i| (scope, i, Rows::all(0..1))).collect()));
    }
    pub fn wait(&mut self, id: Id) { self.0.push_back(Action::Await(id)); }
    pub fn finish(&mut self, id: Id, rows: Range<u64>) {
        self.wait(id);
        self.say(Ask::Close(Rows::all(rows.clone()), (!rows.is_empty()).then_some(id)));
    }
    pub fn cut(&mut self, at: u64, left: Facts, right: Facts) {
        self.0.push_back(Action::Fork(at, left, right));
    }
}

impl Script {
    pub(super) fn collect(&self, rows: Range<u64>, ids: &[Id]) -> Slot {
        let sample = matches!(self.trial, Remake(_)) && rows.start == 1;
        let trace = self.trace.clone();
        slot(Work::Emit, rows, ids, vec![], move |args| {
            if sample { trace.lock().unwrap().sample = true; }
            trace.lock().unwrap().given.extend(args.values.iter().flatten().map(|v| *v.downcast_ref::<u64>().unwrap()));
            ready(0)
        })
    }

    fn counted(&self, work: Work, rows: Range<u64>, spans: Vec<Span>, n: u64) -> Slot {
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
            Stuck => {
                if self.seed & 32 != 0 {
                    f.enter(0, &node, 0..1, vec![read(&node, 1)]);
                    f.ask(0, 0..1);
                    f.wait((0, 0));
                }
                f.say(Ask::Wait);
            }
            Collision | Repeat(_) | Equal | Shrink(_) => {
                let decl = node.declare();
                let mut slots = vec![];
                let mut under = Rows::all(0..1);
                let mut end = 1;
                match self.trial {
                    Collision | Repeat(_) => {
                        slots.push(self.counted(Work::Cell(decl), 0..1, vec![], n));
                        if self.trial == Collision { slots.push(self.counted(Work::Cell(node.declare()), 0..1, vec![], n + 1)); }
                    }
                    Equal => {
                        under = Rows::all(0..n).clip(&(cut..n));
                        slots.push(self.counted(Work::Decode(decl), 0..n, vec![], n));
                    }
                    Shrink(cause) => {
                        end = n;
                        let decode = |args: Inputs<'_, Test>| ready(args.under.iter().fold(0, |m, i| m | (1 << i)));
                        slots = vec![slot(Work::Decode(decl.clone()), 0..n, &[], vec![], decode),
                            slot(Work::Decode(decl), 0..n, &[], vec![], decode)];
                        under = Rows::bits(mask(cause, n, cut));
                    }
                    _ => unreachable!(),
                }
                let out = slots.len() as u32;
                slots.push(self.collect(0..end, &[(0, 0), (0, out - 1)]));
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
            Page(_) | Twice | Unaided => {
                // A lazy visit creates fresh recipes too. Only the declaration path survives.
                let visit = || {
                    let child = root().child(0);
                    let mut slots = vec![self.counted(Work::Open(child.declare()), 0..n, vec![span(1, 0..8)], n)];
                    if !matches!(self.trial, Page(_)) {
                        slots.push(self.counted(Work::Cell(child.declare()), 0..n, vec![], n + 1));
                    }
                    (child, slots)
                };
                let (owner, mut slots) = visit();
                let works: Vec<_> = slots.iter().map(|s| s.work.clone()).collect();
                if self.trial == Twice { trace.lock().unwrap().declarations = works.clone(); }
                if self.trial == Page(When::During) { slots.push(read(&owner, 2)); }
                f.enter(0, &owner, 0..n, slots);
                match self.trial {
                    Page(When::After) => { f.ask(0, 0..1); f.wait((0, 0)); }
                    Page(When::During) => { f.ask(0, 0..2); f.wait((0, 1)); }
                    _ => {}
                }
                for (i, rows, half) in [(1, 0..cut, &mut a), (2, cut..n, &mut b)] {
                    let (child, rebuilt) = visit();
                    let inputs: Vec<_> = rebuilt.into_iter().map(|s| {
                        let (Work::Open(d) | Work::Cell(d)) = &s.work else { unreachable!() };
                        assert_eq!(works[d.index() as usize], s.work);
                        (0, d.index())
                    }).collect();
                    half.enter(i, &child.child(u32::from(i)-1), rows.clone(), vec![self.collect(rows.clone(), &inputs)]);
                    half.ask(0, 0..child.declared());
                    half.ask(i, 0..1);
                    half.finish((i, 0), rows);
                }
                if matches!(self.trial, Unaided) {
                    let mut group = std::mem::take(f);
                    group.cut(cut, a, b);
                    let mut last = Facts::new();
                    last.enter(3, &node.child(3), n..n+1, vec![read(&node.child(3), 9)]);
                    last.ask(3, 0..1);
                    last.finish((3, 0), n..n);
                    f.cut(n, group, last);
                    return n + 1;
                }
                f.cut(cut, a, b);
                return n;
            }
            Join(k) | JoinTiming(k) | Dictionary(k) => {
                let mut spans: Vec<_> = (0..k as u32).map(|v| span(v, 0..8)).collect();
                let mut slots = vec![];
                let mut inputs = vec![];
                if matches!(self.trial, Dictionary(_)) {
                    slots.push(self.counted(Work::Open(node.child(1).declare()), 0..1, vec![spans.remove(0)], 1));
                    inputs.push((0, 0));
                }
                let out = slots.len() as u32;
                let dictionary = matches!(self.trial, Dictionary(_));
                let join = slot(Work::Emit, 0..1, &inputs, spans, move |_| {
                    let mut log = trace.lock().unwrap();
                    let landed = log.landed;
                    if !dictionary { log.made_at.push(landed); }
                    ready(1)
                });

                slots.push(join);
                f.enter(0, &node, 0..1, slots);
                f.ask(0, 0..out + 1);
                f.finish((0, out), 0..1);
            }
            Divide(workers) => {
                let (n, cut) = (n << 18, cut << 18);
                let piece = |f: &mut Facts, i, rows: Range<u64>| {
                    let log = trace.clone();
                    let slot = slot(Work::Emit, rows.clone(), &[], vec![], move |args| {
                        log.lock().unwrap().parts.push((args.rows.start, args.rows.end - args.rows.start));
                        ready(1)
                    });
                    f.enter(i, &node.child(i as u32), rows.clone(), vec![slot]);
                    f.ask(i, 0..1);
                    f.finish((i, 0), rows);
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
            _ => return self.events(f),
        }
        1
    }
}

impl Script {
    fn events(&self, f: &mut Facts) -> u64 {
        let (n, _) = shape(self.seed);
        let node = root();
        let trace = self.trace.clone();
        let (mut a, mut b) = (Facts::new(), Facts::new());
        let weight = |bytes| slot(Work::Cell(node.declare()), 0..1, &[], vec![],
            move |_| Ok(Step::Ready(Value::new(n), bytes)));
        match self.trial {
            Last(empty) => {
                f.enter(0, &node, 0..1, vec![self.counted(Work::Emit, 0..1, vec![span(1, 0..8)], 1), read(&node, 2)]);
                f.ask(0, 0..2);
                f.finish((0, 0), 0..u64::from(!empty));
                return 1;
            }
            FailedCharge | Failure(ErrorAt::Required | ErrorAt::Optional) => {
                let mut slots = vec![read(&node, 2)];
                if !matches!(self.trial, FailedCharge) {
                    let optional = matches!(self.trial, Failure(ErrorAt::Optional));
                    let spans = if optional { vec![] } else { vec![span(1, 0..8)] };
                    let mut user = slot(Work::Emit, 0..1, &[(0, 0)], spans, |args| {
                        if args.bytes.is_empty() && args.values[0].is_none() {
                            Ok(Step::More(vec![span(1, 0..8)]))
                        } else { ready(1) }
                    });
                    user.inputs[0].required = !optional;
                    slots.push(user);
                }
                let count = slots.len() as u32;
                f.enter(0, &node, 0..1, slots);
                f.ask(0, 0..count);
                f.finish((0, count - 1), 0..1);
                return 1;
            }
            Failure(ErrorAt::BeyondLimit) | Big => {
                for (i, half) in [(0, &mut a), (1, &mut b)] {
                    let rows = i..i + 1;
                    let big = matches!(self.trial, Big);
                    let size = if big { n } else { 8 };
                    half.enter(i as u16, &node.child(i as u32), rows.clone(),
                        vec![slot(Work::Emit, rows.clone(), &[], vec![span(i as u32 + 1, 0..size)], move |_| Ok(Step::Ready(Value::new(1u64), if big { n as usize } else { 0 })))]);
                    half.ask(i as u16, 0..1);
                    half.finish((i as u16, 0), rows);
                }
            }
            Retry(on) => {
                f.enter(0, &node, 0..2, vec![read(&node, 1), slot(Work::Cell(node.declare()), 0..1,
                    &[], vec![span(9, 0..1)], |_| ready(1))]);
                a.ask(0, 1..2);
                a.wait((0, 1));
                if matches!(on, RetryOn::NewAsker) {
                    a.ask(0, 0..1);
                    a.finish((0, 0), 0..1);
                } else {
                    a.say(Ask::Close(Rows::all(0..u64::from(matches!(on, RetryOn::Memory))),
                        matches!(on, RetryOn::Memory).then_some((0, 1))));
                }
                b.ask(0, 0..1);
                b.finish((0, 0), if matches!(on, RetryOn::Head) { 1..2 } else { 1..1 });
            }
            Close(_) | Abandon => {
                let reject = slot(Work::Cell(node.declare()), 0..1, &[], vec![span(1, 0..8)], move |_| {
                    trace.lock().unwrap().closed.push(0);
                    ready(0)
                });
                a.enter(0, &node.child(0), 0..1, vec![reject, read(&node, 2)]);
                a.ask(0, 0..2);
                a.finish((0, 0), 0..0);
                let mut slots = vec![read(&node, 3)];
                if matches!(self.trial, Abandon) {
                    slots.push(slot(Work::Cell(node.declare()), 1..2, &[], vec![span(2, 0..8)], move |_| ready(n)));
                    slots.push(self.collect(1..2, &[(1, 1)]));
                }
                b.enter(1, &node.child(1), 1..2, slots);
                b.ask(1, 0..1);
                if matches!(self.trial, Abandon) {
                    b.wait((1, 0));
                    b.ask(1, 1..3);
                    b.finish((1, 2), 1..2);
                } else { b.finish((1, 0), 1..2); }
            }
            Overlap(when) => {
                let ranges = ranges(self.seed);
                for (i, half, asks) in [(0, &mut a, &ranges[..1]), (1, &mut b, &ranges[1..])] {
                    let log = trace.clone();
                    let spans = asks.iter().map(|(v, r)| span(*v, r.clone())).collect();
                    let rows = i as u64..i as u64 + 1;
                    let mut slots = vec![slot(Work::Emit, rows.clone(), &[], spans, move |args| {
                        let mut log = log.lock().unwrap();
                        log.slices.resize(3, vec![]);
                        for (j, bytes) in args.bytes.iter().enumerate() { log.slices[i + j] = bytes.to_vec(); }
                        ready(1)
                    })];
                    let gate = i == 1 && !matches!(when, When::Before);
                    if gate { slots.push(read(&node, 9)); }
                    half.enter(i as u16, &node.child(i as u32), rows.clone(), slots);
                    if gate { half.ask(1, 1..2); half.wait((1, 1)); }
                    half.ask(i as u16, 0..1);
                    half.finish((i as u16, 0), rows);
                }
            }
            Pressure | Leave(_) => {
                let running = matches!(self.trial, Leave(true));
                let pressure = matches!(self.trial, Pressure);
                let end = if running || pressure { 2 } else { 1 };
                f.enter(0, &node, 0..end, vec![weight(8)]);
                if pressure { f.enter(1, &node.child(0), 0..1, vec![weight(4)]); }
                f.ask(0, 0..1);
                if pressure { f.ask(1, 0..1); f.wait((1, 0)); }
                f.wait((0, 0));
                if pressure { a.say(Ask::Close(Rows::all(0..0), None)); }
                else {
                    a.enter(1, &node.child(0), 0..1, vec![self.collect(0..1, &[(0, 0)])]);
                    a.ask(1, 0..1);
                    a.finish((1, 0), 0..1);
                }
                let mut tail = if end == 2 { self.collect(1..2, &[(0, 0)]) } else { read(&node, 2) };
                if pressure { tail.spans.push(span(1, 0..4)); }
                b.enter(2, &node.child(1), 1..2, vec![tail]);
                if end == 2 { b.ask(0, 0..1); }
                b.ask(2, 0..1);
                b.finish((2, 0), 1..if pressure { 2 } else { 1 });
            }
            RoundTrip | Rate(_) => return self.policy(f),
            _ => unreachable!(),
        }
        f.cut(1, a, b);
        2
    }
}

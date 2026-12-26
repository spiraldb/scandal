//! Generate a tree of regions. A scope can be laid out as soon as its
//! parent is visited. Its slots refer to scopes that the entering region
//! holds: enclosing ones, or the scope of the other half of its cut. A
//! scope takes the lowest number that no scope of that region has.
use super::*;
use scandal_next_core::seam::{Input, Inputs, Layout, Node, Recipes, Standing, Standings, Step, Value};

pub(super) type Id = (usize, usize);
pub(super) type Edge = (Id, bool);
pub(super) type Address = (u8, u64);
pub(super) type Trace = Arc<Mutex<Ledger>>;

#[derive(Debug, Clone, Default)]
pub(super) struct Recipe {
    pub key: u32,
    pub inputs: Vec<Edge>,
    pub spans: Vec<(u8, Range<u64>)>,
    pub more: usize,
    pub weight: usize,
    pub skip: u64,
}

impl Recipe {
    pub fn span(&self, i: usize) -> Span {
        let (v, bytes) = &self.spans[i];
        Span::new(Source::new(b"file", &[*v]), bytes.clone())
    }

    pub fn under(&self, n: u64) -> Rows { Rows::all(self.skip..n) }
}

#[derive(Debug)]
pub(super) struct Block {
    pub at: u16,
    pub rows: Range<u64>,
    pub slots: Vec<Recipe>,
}

#[derive(Debug, Default)]
pub(super) struct Visit {
    /// Asked before the region enters its own scopes.
    first: Vec<Id>,
    /// Asked once another region has: its input is in a scope that this one does not hold.
    join: Vec<Id>,
    enter: Vec<usize>,
    early: Vec<Id>,
    gate: Option<Id>,
    cut: Option<u64>,
    pub emit: Option<Id>,
    pub fail: bool,
    pub empty: bool,
    rank: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Trouble { None, Error, Short, Recipe, Frontier, Submit, Cancel, Stall }

#[derive(Debug)]
pub(super) struct Case {
    pub workers: usize,
    pub memory: usize,
    pub slots: usize,
    pub ordered: bool,
    pub trouble: Trouble,
    pub at: usize,
    pub pace: u64,
    pub n: u64,
    pub blocks: Vec<Block>,
    visits: BTreeMap<(u64,u64), Visit>,
}

impl Case {
    /// Seal the scopes of a region that is not cut again, as readers do, mark
    /// some asks as evidence and hand out several regions at a time.
    pub fn private(&self) -> bool { self.pace & 1 == 1 }

    /// The scope of the second half of a cut reads from the scope of the first half too.
    fn sideways(&self) -> bool { self.pace & 32 != 0 }

    /// A slot with an input in a scope that ends before its own. Only the region that
    /// enters its scope is sure to hold that input, so it asks.
    fn outlives(&self, id: Id) -> bool {
        let rows = &self.blocks[id.0].rows;
        self.get(id).inputs.iter().any(|&((b,_),_)| self.blocks[b].rows.end < rows.end || rows.start < self.blocks[b].rows.start)
    }

    // Independent page discoveries still have one declaring plan. Place
    // aliases at the root, including aliases inside the same layout.
    pub fn shared(&self, key: u32) -> bool {
        self.blocks.iter().flat_map(|block| &block.slots)
            .filter(|s| s.key == key).take(2).count() == 2
    }
}

// Missing choices mean zero. Deleting any stretch of the tape still
// describes a valid tree, with fresh numbering and topological inputs.
pub(super) struct Draws<'a>(pub &'a [u8], pub Vec<u8>);
impl Draws<'_> {
    fn pick(&mut self, n: usize) -> usize {
        let value = self.0.split_off_first().copied().unwrap_or(0) as usize % n;
        self.1.push(value as u8);
        value
    }

    pub fn case(&mut self) -> Case {
        let n = match self.pick(16) {
            15 => 32 + self.pick(48),
            _ => 1 + self.pick(6),
        } as u64;
        let mut c = Case {
            n, workers: [1,2,2,4,8,32][self.pick(6)], memory: [0,1,4,16,256][self.pick(5)],
            slots: 1 + self.pick(4), ordered: self.pick(4) != 1,
            trouble: match self.pick(16) {
                1 | 2 => Trouble::Error, 3 => Trouble::Short, 4 => Trouble::Recipe,
                5 => Trouble::Frontier, 6 => Trouble::Submit, 7 | 8 => Trouble::Cancel,
                9 => Trouble::Stall, _ => Trouble::None,
            },
            at: self.pick(4), pace: self.pick(256) as u64,
            blocks: vec![], visits: BTreeMap::new(),
        };
        if let Ok(n) = env::var("SCENARIO_WORKERS") {
            c.workers = n.parse().unwrap();
            assert!((1..=64).contains(&c.workers));
        }
        if c.trouble == Trouble::Cancel {
            c.at = self.pick(256);
            if c.pace%4 != 0 { c.at %= 64; }
        }
        if c.trouble == Trouble::Stall { c.n = 64 + self.pick(64) as u64; }
        let width = 2 + self.pick(6);
        let n = c.n;
        self.visit(&mut c, 0..n, vec![], width);
        c
    }

    /// The tree of `case` with shapes that it cannot make. They are drawn after it, so that a
    /// recorded seed keeps its case.
    pub fn linked(&mut self) -> Case {
        let mut c = self.case();
        if c.n <= 32 {
            if self.pick(3) == 1 { self.pages(&mut c); }
            if self.pick(3) == 1 { self.late(&mut c); }
        }
        c
    }

    /// Independent leaves find the same page, and the same work that reads it. Some close
    /// without waiting for either.
    fn pages(&mut self, c: &mut Case) {
        let start = self.pick(16) as u64;
        let mut chain = vec![Recipe { key: u32::MAX, spans: vec![(0,start..start+1)], ..Recipe::default() }];
        for i in 0..=self.pick(2) as u32 {
            let spans = if self.pick(3) == 1 { vec![(1,start+2..start+3)] } else { vec![] };
            chain.push(Recipe { key: u32::MAX-1-i, spans, weight: self.pick(3), ..Recipe::default() });
        }
        let required = self.pick(4) != 1;
        let leaves: Vec<_> = c.visits.iter().filter(|(_,v)| v.cut.is_none()).map(|(&rows,_)| rows).collect();
        for (lo,hi) in leaves {
            let role = self.pick(4);
            if role == 0 { continue; }
            let mut b = c.visits[&(lo,hi)].enter[0];
            let apart = self.pick(3) == 1;
            let mut last = None;
            for s in &chain {
                let mut s = s.clone();
                s.inputs.extend(last.map(|id| (id,required)));
                c.blocks[b].slots.push(s);
                last = Some((b,c.blocks[b].slots.len()-1));
                if apart && c.blocks[b].at < 1000 { b = c.late_block(lo..hi,vec![]); c.visits.get_mut(&(lo,hi)).unwrap().enter.push(b); }
            }
            let v = c.visits.get_mut(&(lo,hi)).unwrap();
            if role == 1 { v.early.extend(last); } else { v.emit = last; }
        }
    }

    /// The left leaf of a cut asks an input in a scope that only it holds, then enters its own
    /// scopes, then asks the user of that input, whose scope reaches the regions to the right.
    fn late(&mut self, c: &mut Case) {
        let cuts: Vec<_> = c.visits.iter().filter(|(rows,v)| v.cut == Some(rows.0+1)).map(|(&rows,_)| rows).collect();
        if cuts.is_empty() { return; }
        let (lo,hi) = cuts[self.pick(cuts.len())];
        let key = 4*c.blocks.len() as u32;
        let start = self.pick(16) as u64;
        let spans = vec![(self.pick(2) as u8,start..start+1+self.pick(2) as u64)];
        let input = c.late_block(lo..lo+1,vec![
            Recipe { key: key+1, spans, weight: self.pick(3), ..Recipe::default() },
            Recipe { key: key+2, ..Recipe::default() },
        ]);
        let spans = if self.pick(3) == 1 { vec![(1,start+2..start+3)] } else { vec![] };
        let user = c.late_block(lo..hi,vec![
            Recipe { key: key+5, spans, inputs: vec![((input,0),self.pick(4) != 1)], ..Recipe::default() },
        ]);
        c.visits.get_mut(&(lo,hi)).unwrap().enter.extend([input,user]);
        let emit = self.pick(2) == 1;
        let v = c.visits.get_mut(&(lo,lo+1)).unwrap();
        v.first = vec![(input,0),(input,1)];
        if emit { v.emit = Some((user,0)); } else { v.early.push((user,0)); }
        for (_,v) in c.visits.iter_mut().filter(|(rows,v)| v.cut.is_none() && rows.0 > lo && rows.1 <= hi) {
            if self.pick(3) != 1 { v.join.push((user,0)); }
        }
    }

    fn block(&mut self, c: &mut Case, rows: Range<u64>, held: &[Id], width: usize) -> usize {
        let index = c.blocks.len();
        let at = (0..).find(|at| !held.iter().any(|&(b,_)| c.blocks[b].at == *at)).unwrap();
        let mut slots = vec![];
        let mut possible: Vec<_> = held.iter().copied().filter(|&(b,_)| c.sideways() || meets(&rows,&c.blocks[b].rows)).collect();
        for i in 0..=self.pick(3) {
            let mut s = Recipe { key: (index * 4 + i + 1) as u32, ..Recipe::default() };
            if !possible.is_empty() {
                for _ in 0..self.pick(3) {
                    s.inputs.push((possible[self.pick(possible.len())], self.pick(3) != 1));
                }
            }
            s.weight = self.pick(5);
            s.skip = self.pick(2) as u64;
            for _ in 0..[0,1,1,1,2,3][self.pick(6)] {
                let start = self.pick(width) as u64 * 2;
                s.spans.push(((self.pick(5) == 1) as u8, start..start + 1 + self.pick(3) as u64));
            }
            if !s.spans.is_empty() { s.more = self.pick(s.spans.len()+1); }
            // Independent visits can discover the very same page.
            if self.pick(7) == 1 && c.n <= 32 {
                s = Recipe { spans: vec![(0,0..1)], ..Recipe::default() };
            }
            slots.push(s);
            possible.push((index,i));
        }
        c.blocks.push(Block { at, rows, slots });
        index
    }

    fn visit(&mut self, c: &mut Case, rows: Range<u64>, mut held: Vec<Id>, width: usize) -> u64 {
        let (lo,hi) = (rows.start,rows.end);
        held.retain(|&(b,_)| meets(&rows,&c.blocks[b].rows));
        let mut v = Visit::default();
        if hi-lo > 1 { v.cut = Some(lo + 1 + self.pick((hi-lo-1) as usize) as u64); }
        if v.cut.is_none() || self.pick(3) == 1 && hi-lo <= 8 {
            let b = self.block(c,rows.clone(),&held,width);
            v.enter.push(b);
            held.extend(c.ids(b));
        }
        if let Some(mid) = v.cut && hi-lo <= 8 {
            for range in [lo..mid,mid..hi] {
                if self.pick(3) == 1 {
                    let b = self.block(c,range,&held,width);
                    v.enter.push(b);
                    held.extend(c.ids(b));
                }
            }
        }
        v.early = held.iter().copied().filter(|_| self.pick(3) == 1).collect();
        if !v.early.is_empty() && self.pick(2) == 1 { v.gate = Some(v.early[self.pick(v.early.len())]); }
        for &b in &v.enter { v.early.extend(c.ids(b).filter(|&id| c.outlives(id))); }
        let rank = if let Some(mid) = v.cut {
            let a = self.visit(c,lo..mid,held.clone(),width);
            a.min(self.visit(c,mid..hi,held,width))
        } else {
            v.emit = Some(held[self.pick(held.len())]);
            v.fail = self.pick(24) == 1 && c.n <= 32;
            v.empty = self.pick(8) == 1;
            self.pick(32) as u64
        };
        v.rank = rank;
        c.visits.insert((lo,hi),v);
        rank
    }
}

pub(super) fn meets(a: &Range<u64>, b: &Range<u64>) -> bool { a.start < b.end && b.start < a.end }

impl Case {
    /// A scope whose number no other has.
    fn late_block(&mut self, rows: Range<u64>, slots: Vec<Recipe>) -> usize {
        self.blocks.push(Block { at: 1000 + self.blocks.len() as u16, rows, slots });
        self.blocks.len()-1
    }

    pub fn ids(&self, b: usize) -> impl Iterator<Item=Id> { (0..self.blocks[b].slots.len()).map(move |i| (b,i)) }
    pub fn get(&self, (b,i): Id) -> &Recipe { &self.blocks[b].slots[i] }
    pub fn visit(&self, r: &Range<u64>) -> &Visit { &self.visits[&(r.start,r.end)] }
    fn ask(&self, f: &mut Facts, id: Id, list: &mut Vec<Id>) {
        if !f.asked.insert(id) { return; }
        for &(input,_) in &self.get(id).inputs {
            if f.held.contains(&input.0) { self.ask(f,input,list); }
        }
        list.push(id);
    }
}

#[derive(Clone)]
pub(super) struct Walk(pub Arc<Case>, pub Trace);

#[derive(Clone,Default)]
pub(super) struct Facts {
    entered: usize, began: bool, sent: bool, asked: BTreeSet<Id>, seen: BTreeSet<Id>, held: Vec<usize>,
}

impl Frontier<Test> for Walk {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>, Facts) { (0..self.0.n,Facts::default()) }
    fn rank(&self, r: &Region, _: &Facts) -> u64 { self.0.visit(&r.rows).rank }
    fn split(&self, r: &Region, mut f: Facts, at: u64) -> (Facts,Facts) {
        f.entered = 0;
        f.began = false;
        f.sent = false;
        let half = |rows: Range<u64>| {
            let mut f = f.clone();
            f.held.retain(|&b| meets(&rows,&self.0.blocks[b].rows));
            f
        };
        (half(r.rows.start..at),half(at..r.rows.end))
    }
    fn next(&self, r: &Region, f: &mut Facts, made: &[Made<'_,Test>], view: &dyn Standings) -> Ask<Test> {
        let c = &self.0;
        let v = c.visit(&r.rows);
        let mut l = self.1.lock().unwrap();
        if l.inject(c,Trouble::Frontier) { drop(l); unwind(); }
        l.begun.insert((r.rows.start,r.rows.end));
        for m in made {
            let Some(&b) = f.held.iter().find(|&&b| c.blocks[b].at == m.scope) else { l.bad("unexpected report"); continue };
            let id = (b,m.slot as usize);
            if !f.asked.contains(&id) || !f.seen.insert(id) { l.bad("unexpected report"); }
            l.report(c,id,m.value);
        }
        for &id in &f.asked {
            if !meets(&r.rows,&c.blocks[id.0].rows) { continue; }
            match view.standing(c.blocks[id.0].at,id.1 as u32) {
                None => l.bad("missing slot"),
                Some(Standing::Made) if !l.finished.contains(&c.get(id).key) && l.eval(c,id).is_ok() => l.bad("premature standing"),
                _ => {}
            }
        }
        let slots = |l: &mut Ledger, list: Vec<Id>| {
            for &id in &list { l.ask(c,id); }
            Ask::Slots(list.iter().map(|&id| (c.blocks[id.0].at,id.1 as u32,c.get(id).under(c.n))).collect())
        };
        if !std::mem::replace(&mut f.began,true) && !v.first.is_empty() {
            let mut list = vec![];
            for &id in &v.first { c.ask(f,id,&mut list); }
            return slots(&mut l,list);
        }
        if let Some(&b) = v.enter.get(f.entered) {
            f.entered += 1;
            f.held.push(b);
            let root = Node::root(b"table");
            let mut layout = Layout::new(c.blocks[b].at,root.child(b as u32).id(),c.blocks[b].rows.clone());
            for revision in [0,1] { layout.source(Name { object:b"file", revision:&[revision] }); }
            if c.private() && v.cut.is_none() { layout.seal(); }
            for s in &c.blocks[b].slots {
                let inputs: Vec<_> = s.inputs.iter().map(|&((a,i),required)| Input { scope:c.blocks[a].at,slot:i as u32,required }).collect();
                let spans: Vec<_> = (0..s.spans.len()-s.more).map(|i| s.span(i)).collect();
                let decl = root.child(s.key).declare();
                let work = match s.key%3 {
                    0 => Work::Open(decl),
                    1 => Work::Cell(decl),
                    _ => Work::Decode(decl),
                };
                let slot = layout.slot(work,0..c.n,&inputs,&spans);
                if c.shared(s.key) { layout.reach(slot,0..c.n); }
                if c.private() && s.key%5 == 0 { layout.evidence(slot); }
            }
            return Ask::Enter(layout.with(Box::new(Book(self.clone(),b))));
        }
        let mut list = vec![];
        if !std::mem::replace(&mut f.sent,true) {
            for &id in &v.early { c.ask(f,id,&mut list); }
        }
        if let Some(id) = v.emit && v.gate.is_none_or(|g| f.seen.contains(&g)) {
            c.ask(f,id,&mut list);
        }
        for &id in &v.join {
            if view.standing(c.blocks[id.0].at,id.1 as u32) != Some(Standing::Unasked) { c.ask(f,id,&mut list); }
        }
        if !list.is_empty() { return slots(&mut l,list); }
        if v.gate.is_some_and(|g| !f.seen.contains(&g)) { return Ask::Wait; }
        if let Some(at) = v.cut { l.cuts.insert(at); return Ask::Cut(at); }
        let id = v.emit.unwrap();
        if !f.seen.contains(&id) { return Ask::Wait; }
        let row = r.rows.start;
        l.close(c,row);
        if v.fail { return Ask::Fail(100 + row as u32); }
        Ask::Close(Rows::all(row..row+u64::from(!v.empty)),Some((c.blocks[id.0].at,id.1 as u32)))
    }
}

struct Book(Walk,usize);
impl Recipes<Test> for Book {
    fn run(&self, i: u32, input: Inputs<'_,Test>) -> Result<Step,u32> {
        let (Walk(c,trace),b) = (&self.0,self.1);
        let id = (b,i as usize);
        let s = c.get(id);
        let mut l = trace.lock().unwrap();
        if l.inject(c,Trouble::Recipe) { drop(l); unwind(); }
        l.run(c,id,&input);
        if input.bytes.len() < s.spans.len() {
            let j = input.bytes.len();
            l.want(c,id,&s.spans[j]);
            return Ok(Step::More(vec![s.span(j)]));
        }
        let value = combine(s.key,input.under.count(),input.values.iter().map(|v| v.map(number)),
            input.bytes.iter().flat_map(|part| part.iter().copied()));
        let marker = Arc::new(());
        l.values.push((Arc::downgrade(&marker),s.weight,id));
        Ok(Step::Ready(Value::new((value,marker)),s.weight))
    }
}

// Long streams with a known maximum region footprint. Each leaf has one
// private backing and one decoded value, both witnessed by the ledger.
impl Case {
    pub fn stream(&self) -> Self {
        let workers = self.workers;
        let n = (3*workers+12) as u64;
        let mut c = Case {
            workers, n, slots: self.slots, memory: self.memory,
            trouble: Trouble::None, at: 0, pace: self.pace, ordered: self.ordered,
            blocks: vec![], visits: BTreeMap::new(),
        };
        for row in 0..n {
            if row+1 < n {
                c.visits.insert((row,n),Visit { cut: Some(row+1), rank: row, ..Visit::default() });
            }
            let id = c.blocks.len();
            let recipe = Recipe {
                key: id as u32+1, weight: 8,
                spans: vec![((row%2) as u8,2*row..2*row+1)], ..Recipe::default()
            };
            c.blocks.push(Block { at: 0, rows: row..row+1, slots: vec![recipe] });
            c.visits.insert((row,row+1),Visit {
                enter: vec![id], emit: Some((id,0)), rank: row, ..Visit::default()
            });
        }
        c
    }
}

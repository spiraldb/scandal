use super::*;
use std::hash::{DefaultHasher, Hash, Hasher};

// The reverse list is threaded through the input edges as users are asked.
// An unused slot never even joins a list.
#[derive(Clone, Copy)]
pub(super) struct Edge {
    pub(super) input: Input,
    pub(super) generation: usize,
    source: usize,
    user: usize,
    next: usize,
}

const END: usize = usize::MAX;

pub(super) enum State<K: Kinds,F: Send,R: Send> {
    Idle,
    Waiting(usize),
    Shared(OnceLock<Box<Claim<K,F,R>>>),
    Made(Answer<K>),
    // The notification arrived. The answer stays in the held block.
    Reported,
}

pub(super) struct Declaration<K: Kinds> {
    pub(super) work: Work,
    pub(super) rows: Range<u64>,
    pub(super) recipe: Arc<Scope<K>>,
}

enum Origin<K: Kinds> {
    Local(Declaration<K>),
    Held(usize),
}

pub(super) struct Slot<K: Kinds,F: Send,R: Send> {
    pub(super) scope: u16,
    pub(super) number: u32,
    origin: Origin<K>,
    pub(super) inputs: Range<usize>,
    pub(super) spans: Range<usize>,
    pub(super) under: Option<K::Selection>,
    pub(super) state: State<K,F,R>,
    pub(super) ns: u64,
    pub(super) stamp: Stamp,
    users: usize,
    // The two orders are bounded by the number of slots. Store their
    // indices in the same allocation, independent of the slot at this index.
    pub(super) ready: usize,
    pub(super) made: usize,
    bucket: usize,
    next_key: usize,
}

impl<K: Kinds,F: Send,R: Send> Slot<K,F,R> {
    fn original<'a>(&'a self, held: &'a [Held<K,F,R>]) -> &'a Self {
        match self.origin {
            Origin::Local(_) => self,
            Origin::Held(h) => &held[h].shared.as_ref().unwrap().slots[self.number as usize],
        }
    }

    pub(super) fn declaration(&self) -> &Declaration<K> {
        let Origin::Local(d) = &self.origin else { unreachable!() };
        d
    }

    pub(super) fn selection(&self) -> Option<&K::Selection> {
        match &self.state {
            State::Shared(cell) => cell.get().map(|c| &c.under),
            _ => self.under.as_ref(),
        }
    }

    pub(super) fn result<'a>(&'a self, held: &'a [Held<K,F,R>]) -> Option<&'a Answer<K>> {
        let source = if matches!(self.state,State::Reported) { self.original(held) } else { self };
        match &source.state {
            State::Made(v) => Some(v),
            State::Shared(cell) => cell.get()?.answer.get().map(|(_,v)| v),
            _ => None,
        }
    }
}

pub(super) struct Block<K: Kinds,F: Send,R: Send> {
    pub(super) slots: Vec<Slot<K,F,R>>,
    pub(super) edges: Vec<Edge>,
    pub(super) spans: Vec<Span>,
    buckets: usize,
}

impl<K: Kinds,F: Send,R: Send> Block<K,F,R> {
    pub(super) fn new() -> Self {
        Self { slots: Vec::new(), edges: Vec::new(), spans: Vec::new(), buckets: 0 }
    }

    // Index only demanded keys, by declaration and start row. Always
    // compare the complete key on a hit, including the opaque selection.
    fn bucket(&self, i: usize, held: &[Held<K,F,R>]) -> usize {
        let s = self.slots[i].original(held).declaration();
        let ordinal = match &s.work {
            Work::Cell(d) | Work::Open(d) | Work::Decode(d) | Work::Narrow(d) => {
                let mut hash = DefaultHasher::new();
                d.hash(&mut hash);
                hash.finish() as u32
            }
            Work::Eval(_,e,g) => e.0 ^ g.0 as u32,
            Work::Emit => 0,
        };
        (u64::from(ordinal) ^ s.rows.start).wrapping_mul(0x9e3779b97f4a7c15) as usize % self.buckets
    }

    pub(super) fn check_key(&mut self, held: &[Held<K,F,R>], i: usize, under: &K::Selection) -> Result<(),&'static str> {
        if self.buckets == 0 {
            self.buckets = self.slots.len();
        } else if self.slots.len() > 2*self.buckets {
            self.buckets = self.slots.len();
            for s in &mut self.slots { s.bucket = END; }
            for j in 0..self.slots.len() {
                if j != i && self.slots[j].original(held).selection().is_some() {
                    let b = self.bucket(j,held);
                    self.slots[j].next_key = mem::replace(&mut self.slots[b].bucket,j);
                }
            }
        }
        let b = self.bucket(i,held);
        let s = self.slots[i].original(held).declaration();
        let mut j = self.slots[b].bucket;
        while j != END {
            let other = self.slots[j].original(held);
            let d = other.declaration();
            if d.rows == s.rows && d.work == s.work && other.selection() == Some(under) {
                return Err("duplicate key");
            }
            j = self.slots[j].next_key;
        }
        self.slots[i].next_key = mem::replace(&mut self.slots[b].bucket,i);
        Ok(())
    }

    // Usually already sorted. A later subscriber can ask for old values
    // in any order. Only that case needs a temporary permutation.
    pub(super) fn order_reports(&mut self, n: usize) {
        let reports = &self.slots[..n];
        let key = |i: usize| self.slots[i].stamp;
        if reports.windows(2).all(|pair| key(pair[0].made) <= key(pair[1].made)) { return; }
        let mut order: SmallVec<[usize; 12]> = reports.iter().map(|s| s.made).collect();
        order.sort_unstable_by_key(|&i| key(i));
        for (s,i) in self.slots.iter_mut().zip(order) { s.made = i; }
    }

    pub(super) fn push(&mut self, scope: u16, number: u32, owner: &Arc<Scope<K>>, held: &[Held<K,F,R>]) {
        let spec = owner.layout().get(number).unwrap();
        let inputs = self.edges.len()..self.edges.len()+spec.inputs.len();
        let spans = self.spans.len()..self.spans.len()+spec.spans.len();
        for &input in spec.inputs {
            let h = held.iter().find(|h| h.at == input.scope).unwrap();
            let source = if h.shared.is_none() { h.start + input.slot as usize } else { END };
            self.edges.push(Edge { input,generation: h.generation,source,user: END,next: END });
        }
        self.spans.extend_from_slice(spec.spans);
        let origin = Origin::Local(Declaration { work: spec.work, rows: spec.rows.clone(), recipe: owner.clone() });
        self.insert(scope,number,origin,inputs,spans);
    }

    pub(super) fn watch(&mut self, h: usize, scope: u16, number: u32) {
        self.insert(scope,number,Origin::Held(h),0..0,0..0);
    }

    fn insert(&mut self, scope: u16, number: u32, origin: Origin<K>,
        inputs: Range<usize>, spans: Range<usize>)
    {
        self.slots.push(Slot { scope, number, origin,
            inputs, spans, under: None, state: State::Idle, ns: 0, stamp: (0,0), users: END, ready: 0, made: 0, bucket: END, next_key: END });
    }
}

pub(super) struct Held<K: Kinds,F: Send,R: Send> {
    pub(super) at: u16,
    pub(super) rows: Range<u64>,
    pub(super) generation: usize,
    pub(super) count: usize,
    pub(super) start: usize,
    pub(super) shared: Option<Shared<K,F,R>>,
}

impl<K: Kinds,F: Send,R: Send> Run<K,F,R> {
    pub(super) fn enter(&mut self, scope: Scope<K>) -> Result<(), &'static str> {
        let Owner::Region { region,.. } = &self.owner else { unreachable!() };
        let scope = Arc::new(scope);
        let layout = scope.layout();
        if layout.rows().start < region.rows.start || layout.rows().end > region.rows.end || layout.rows().start > layout.rows().end {
            return Err("scope outside region");
        }
        if self.held.iter().any(|h| h.at == layout.at()) { return Err("scope number still held"); }
        let mut edges = 0;
        let mut spans = 0;
        for i in 0..layout.len() {
            let s = layout.get(i as u32).unwrap();
            for input in s.inputs {
                let count = if input.scope == layout.at() { i } else {
                    self.held.iter().find(|h| h.at == input.scope).map_or(0,|h| h.count)
                };
                if input.slot as usize >= count { return Err("input must precede user"); }
            }
            edges += s.inputs.len();
            spans += s.spans.len();
        }
        self.generation += 1;
        self.held.push(Held { at: layout.at(), rows: layout.rows().clone(), generation: self.generation,
            count: layout.len(), start: self.local.slots.len(), shared: None });
        let b = &mut self.local;
        b.slots.reserve_exact(layout.len());
        b.edges.reserve_exact(edges);
        b.spans.reserve_exact(spans);
        for i in 0..layout.len() {
            b.push(layout.at(),i as u32,&scope,&self.held);
        }
        Ok(())
    }

    pub(super) fn resolve(&self, at: u16, slot: u32) -> Option<usize> {
        let h = self.held.iter().find(|h| h.at == at)?;
        if h.shared.is_some() {
            self.local.slots.iter().position(|s| s.scope == at && s.number == slot)
        } else {
            ((slot as usize) < h.count).then_some(h.start + slot as usize)
        }
    }

    pub(super) fn output(&self, at: u16, slot: u32) -> Answer<K> {
        let Owner::Region { region,.. } = &self.owner else { unreachable!() };
        let result = if let Some(i) = self.resolve(at,slot) {
            self.local.slots[i].result(&self.held).cloned()
        } else {
            self.held.iter().find(|h| h.at == at).and_then(|h| h.shared.as_ref())
                .and_then(|b| b.slots.get(slot as usize)?.result(&self.held).cloned())
        };
        result.unwrap_or_else(|| Err(Failure::Stuck(region.rows.clone(),"unmade emit")))
    }

    pub(super) fn source(&self, e: &Edge) -> Result<usize,&'static str> {
        let i = self.resolve(e.input.scope,e.input.slot)
            .filter(|&i| self.local.slots[i].original(&self.held).selection().is_some())
            .ok_or("unasked input")?;
        if !self.held.iter().any(|h| h.at == e.input.scope && h.generation == e.generation) {
            return Err("input scope has left");
        }
        Ok(i)
    }

    fn enqueue(&mut self, i: usize) {
        self.local.slots[self.ready].ready = i;
        self.ready += 1;
    }

    fn record(&mut self, i: usize) {
        for part in self.local.slots[i].spans.clone() {
            self.bytes[part] = None;
        }
        let stamp = &mut self.local.slots[i].stamp;
        if *stamp == (0,0) {
            self.serial += 1;
            *stamp = (self.epoch.as_ref().map_or(0,|n| n.load(Relaxed)),self.serial);
        }
        self.local.slots[self.made].made = i;
        self.made += 1;
    }

    pub(super) fn absorb(&mut self, i: usize, error: Option<Failure<K>>) {
        let State::Waiting(left) = &mut self.local.slots[i].state else { return };
        if let Some(e) = error {
            self.publish(i,Err(e));
        } else {
            *left -= 1;
            if *left == 0 { self.enqueue(i); }
        }
    }

    pub(super) fn publish(&mut self, i: usize, result: Answer<K>) {
        self.local.slots[i].state = State::Made(result);
        self.notify(i);
    }

    pub(super) fn report(&mut self, i: usize, ns: u64, stamp: Stamp) {
        let s = &mut self.local.slots[i];
        s.ns = ns;
        s.stamp = stamp;
        s.state = State::Reported;
        self.notify(i);
    }

    fn notify(&mut self, i: usize) {
        let mut cursor = self.made;
        self.record(i);
        // Walk newly failed users iteratively, including arbitrarily deep chains.
        while cursor < self.made {
            let i = self.local.slots[cursor].made;
            cursor += 1;
            self.waiting -= 1;
            let mut edge = self.local.slots[i].users;
            while edge != END {
                let e = &self.local.edges[edge];
                edge = e.next;
                let user = e.user;
                let State::Waiting(left) = &mut self.local.slots[user].state else { continue };
                *left -= 1;
                let ready = *left == 0;
                if e.input.required && let Some(Err(error)) = self.local.slots[i].result(&self.held) {
                    self.local.slots[user].state = State::Made(Err(error.clone()));
                    self.record(user);
                } else if ready {
                    self.enqueue(user);
                }
            }
        }
    }

    pub(super) fn execute(&mut self, i: usize, sink: &impl Sink<K,F,R>) -> Result<Step,K::Error> {
        let b = &self.local;
        let s = &b.slots[i];
        let values: Vec<_> = b.edges[s.inputs.clone()].iter()
            .map(|e| b.slots[e.source].result(&self.held).unwrap().as_ref().ok()).collect();
        let bytes: Vec<_> = s.spans.clone().map(|j| self.bytes[j].as_ref().unwrap().clone()).collect();
        let d = s.declaration();
        let inputs = Inputs { rows: d.rows.clone(),under: s.under.as_ref().unwrap(),values:&values,bytes:&bytes };
        let start = sink.now();
        let step = d.recipe.run(s.number,inputs);
        self.local.slots[i].ns += sink.now().saturating_sub(start);
        step
    }
}

impl<K: Kinds,F: Send,R: Send> Token<K,F,R> {
    pub(super) fn ask(&mut self, at: u16, slot: u32, under: K::Selection, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str> {
        let run = &mut self.run;
        let Some(i) = run.resolve(at,slot) else {
            let h = run.held.iter().position(|h| h.at == at && (slot as usize) < h.count)
                .ok_or("no such slot")?;
            return self.watch(h,slot as usize,Some(under),sink);
        };
        let s = &run.local.slots[i];
        if let Some(previous) = s.original(&run.held).selection() {
            return if *previous == under { Ok(()) } else { Err("two selections") };
        }
        run.local.check_key(&run.held,i,&under)?;
        self.bind(i,under,sink)
    }

    pub(super) fn bind(&mut self, i: usize, under: K::Selection, sink: &mut impl Sink<K,F,R>) -> Result<(),&'static str> {
        let run = &mut self.run;
        let inputs = run.local.slots[i].inputs.clone();
        let spans = run.local.slots[i].spans.clone();
        let mut left = spans.len();
        let mut error = None;
        for edge in inputs {
            let e = &run.local.edges[edge];
            let from = if e.source == END { run.source(e)? } else { e.source };
            if run.local.slots[from].original(&run.held).selection().is_none() { return Err("unasked input"); }
            let e = &mut run.local.edges[edge];
            e.source = from;
            let dep = &mut run.local.slots[from];
            if let Some(result) = dep.result(&run.held) {
                if e.input.required && error.is_none() { error = result.as_ref().err().cloned(); }
            } else {
                e.user = i;
                e.next = mem::replace(&mut dep.users,edge);
                left += 1;
            }
        }
        let s = &mut run.local.slots[i];
        // From here the range addresses landed parts, not declarations.
        s.spans = 0..0;
        s.under = Some(under);
        run.waiting += 1;
        s.state = State::Waiting(left);
        if let Some(error) = error {
            run.publish(i,Err(error));
        } else if left == 0 {
            run.enqueue(i);
        } else if !spans.is_empty() {
            let first = run.bytes.len();
            run.bytes.resize_with(first+spans.len(),|| None);
            s.spans = first..run.bytes.len();
            for (n,declared) in spans.enumerate() {
                let part = first+n;
                let span = self.run.local.spans[declared].clone();
                let to = Self::subscribe(&mut self.mail,i);
                sink.request(span,self.run.first,Waiter { to,part });
            }
        }
        Ok(())
    }

    pub(super) fn more(&mut self, i: usize, spans: Vec<Span>, sink: &mut impl Sink<K,F,R>) {
        let run = &mut self.run;
        let s = &mut run.local.slots[i];
        let start = if s.spans.end == run.bytes.len() {
            s.spans.start
        } else {
            let start = run.bytes.len();
            for j in s.spans.clone() {
                let old = run.bytes[j].take();
                run.bytes.push(old);
            }
            start
        };
        let first = run.bytes.len();
        run.bytes.resize_with(first+spans.len(),|| None);
        s.spans = start..run.bytes.len();
        s.state = State::Waiting(spans.len());
        for (n,span) in spans.into_iter().enumerate() {
            let to = Self::subscribe(&mut self.mail,i);
            sink.request(span,self.run.first,Waiter { to,part: first+n });
        }
    }
}

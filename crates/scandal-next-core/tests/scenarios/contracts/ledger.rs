//! The oracle knows the description, device outcomes and frontier lifetimes.
//! It never runs a core to predict another core's answer.
use super::*;
use scandal_next_core::seam::{Inputs, Value};
use std::sync::Weak;

pub(super) fn number(v: &Value) -> u64 { v.downcast_ref::<(u64,Arc<()>)>().unwrap().0 }

pub(super) fn combine(key: u32, rows: u64, args: impl Iterator<Item=Option<u64>>, bytes: impl Iterator<Item=u8>) -> u64 {
    args.map(|v| v.unwrap_or(u64::MAX)).chain(bytes.map(u64::from))
        .fold((key as u64)<<32 | rows, |a,b| a.rotate_left(13).wrapping_add(b).wrapping_mul(31))
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Error { Code(u32), Short(Span), Dropped(Span), Lost, Broken }

impl From<&Fault<Test>> for Error {
    fn from(e: &Fault<Test>) -> Self {
        match e {
            Fault::Format(n) => Self::Code(*n),
            Fault::Short(s) => Self::Short(s.clone()),
            Fault::Dropped(s) => Self::Dropped(s.clone()),
            Fault::Lost(_) => Self::Lost,
            _ => Self::Broken,
        }
    }
}

#[derive(Default)]
struct Byte {
    users: BTreeSet<Id>,
    since: usize,
    issued: bool,
}

#[derive(Default)]
pub(super) struct Ledger {
    pub show: bool,
    pub errors: BTreeSet<&'static str>,
    before_stall: Option<usize>,
    pub begun: BTreeSet<(u64,u64)>,
    pub finished: BTreeSet<u32>,
    pub values: Vec<(Weak<()>,usize,Id)>,
    pub buffers: Vec<(Weak<[u8]>,u8,Range<u64>)>,
    pub cancelled: bool,
    pub panic: bool,
    events: usize,
    asked: BTreeSet<Id>,
    /// Equal shared work asked in several scopes is one piece of work while it can still be
    /// made: that of the first. It reads what the first was bound to.
    same: BTreeMap<Id,Id>,
    calls: BTreeSet<(u32,usize)>,
    closed: BTreeSet<u64>,
    bytes: BTreeMap<Address,Byte>,
    failed: BTreeMap<Id,Error>,
    delivered: BTreeSet<u64>,
    pub stop: bool,
    pub cuts: BTreeSet<u64>,
    pub withdraw: bool,
}

impl Ledger {
    pub fn bad(&mut self, msg: &'static str) { self.errors.insert(msg); }

    pub fn inject(&mut self, c: &Case, what: Trouble) -> bool {
        if c.trouble != what { return false; }
        self.events += 1;
        if self.events != c.at + 1 { return false; }
        self.panic = matches!(what,Trouble::Frontier | Trouble::Recipe | Trouble::Submit);
        true
    }

    fn open(&self, c: &Case, id: Id) -> bool {
        let open = |rows: Range<u64>| rows.into_iter().any(|row| !self.closed.contains(&row));
        if !c.shared(c.get(id).key) { return open(c.blocks[id.0].rows.clone()); }
        // No later ask finds failed work. Only the scopes that asked it hold it.
        let id = self.work(id);
        if !self.doomed(c,id) { return open(0..c.n); }
        self.asked.iter().any(|&asker| self.work(asker) == id && open(c.blocks[asker.0].rows.clone()))
    }

    fn work(&self, id: Id) -> Id { self.same.get(&id).copied().unwrap_or(id) }

    fn doomed(&self, c: &Case, id: Id) -> bool { self.settled(c,id) && self.eval(c,id).is_err() }

    /// The unmade work that reads the work `id`.
    fn users(&self, c: &Case, id: Id) -> impl Iterator<Item=Id> {
        self.asked.iter().copied().filter(move |&user| self.work(user) == user
            && c.get(user).inputs.iter().any(|&(i,_)| self.work(i) == id) && !self.settled(c,user))
    }

    // A failed flight decides every slot bound to it, even across a cut.
    fn settled(&self, c: &Case, id: Id) -> bool {
        let id = self.work(id);
        let s = c.get(id);
        if self.finished.contains(&s.key) { return true; }
        let failed = |&(i,required): &Edge| required && self.settled(c,i) && self.eval(c,i).is_err();
        s.inputs.iter().any(failed) || self.failed.contains_key(&id)
    }

    // A slot is kept while a row of its scope is open, and for an unmade
    // slot that reads it, whose scope can go on after a cut.
    fn live(&self, c: &Case, id: Id) -> bool {
        self.open(c,id) || self.users(c,self.work(id)).any(|user| self.live(c,user))
    }

    // A read serves rows through a slot of a scope that meets them, or
    // through an unmade slot bound to that one, wherever its scope lies: the
    // region that waits for the user makes the input when its scope has left.
    fn serves(&self, c: &Case, id: Id, rows: &Range<u64>) -> bool {
        self.asked.iter().any(|&asker| self.work(asker) == id && meets(&c.blocks[asker.0].rows,rows))
            || self.users(c,id).any(|user| self.serves(c,user,rows))
    }

    fn sweep(&mut self, c: &Case) {
        let users = self.bytes.values().flat_map(|b| &b.users);
        let dead: BTreeSet<Id> = self.asked.iter().chain(users).copied().filter(|&id| !self.live(c,id)).collect();
        self.asked.retain(|id| !dead.contains(id));
        self.bytes.retain(|_,byte| {
            byte.users.retain(|id| !dead.contains(id));
            !byte.users.is_empty()
        });
    }

    pub fn ask(&mut self, c: &Case, id: Id) {
        let s = c.get(id);
        if self.show { eprintln!("ask {id:?} key {} in {:?}",s.key,c.blocks[id.0].rows); }
        if self.asked.contains(&id) { return; }
        let same = c.shared(s.key).then(|| self.asked.iter().copied().find(|&other| c.get(other).key == s.key
            && self.work(other) == other && !self.doomed(c,other))).flatten();
        self.asked.insert(id);
        if let Some(same) = same { self.same.insert(id,same); }
        else {
            for span in &s.spans[..s.spans.len()-s.more] { self.want(c,id,span); }
        }
    }

    pub fn want(&mut self, c: &Case, id: Id, (v,r): &(u8,Range<u64>)) {
        let id = self.work(id);
        // A made slot has let its inputs go. One that left with it claims no byte now.
        self.sweep(c);
        for off in r.clone() {
            let byte = self.bytes.entry((*v,off)).or_insert_with(|| Byte { since: self.closed.len(), ..Byte::default() });
            byte.users.insert(id);
        }
    }

    pub fn close(&mut self, c: &Case, row: u64) {
        if self.show { eprintln!("close {row}"); }
        if !self.closed.insert(row) { self.bad("double close"); }
        // Shared declarations now live through the last root user. Never
        // forget a maker or accept rejection of a generated alias.
        self.sweep(c);
    }

    pub fn published(&self, c: &Case) -> usize {
        if c.ordered { (0..c.n).take_while(|r| self.closed.contains(r)).count() }
        else { self.closed.len() }
    }

    pub fn epoch(&self) -> u64 { self.closed.len() as u64 }

    pub fn submit(&mut self, c: &Case, bank: bool, v: u8, read: &Read) {
        self.before_stall.get_or_insert(self.begun.len());
        if self.show { eprintln!("submit #{} rev {v} {:?} at {}",read.ticket(),read.span().bytes,read.issued_ns()); }
        for off in read.span().bytes.clone() {
            let Some(b) = self.bytes.get(&(v,off)) else { continue };
            // Stepped returns several regions' reads together. A retired
            // request can precede this demand even within the same turn.
            if !bank && read.issued_ns() < b.since as u64 { continue; }
            if b.issued { self.errors.insert("duplicate read"); }
            // The device drains after the racing turns. Another worker can
            // cut the head between admission and this observation.
            if bank && c.ordered && c.memory == 0
                && !b.users.iter().any(|&id| self.serves(c,id,read.head_at_issue().unwrap())) {
                self.errors.insert("debt outside head");
            }
            self.bytes.get_mut(&(v,off)).unwrap().issued = true;
        }
    }

    pub fn land(&mut self, bank: bool, v: u8, read: &Read, error: Option<Error>) {
        if self.show {
            let claimed = read.span().bytes.clone().any(|x| self.bytes.contains_key(&(v,x)));
            eprintln!("land #{} rev {v} {:?} {error:?} claimed={claimed}",read.ticket(),read.span().bytes);
        }
        for off in read.span().bytes.clone() {
            if let Some(b) = self.bytes.get_mut(&(v,off)) {
                if !bank && read.issued_ns() < b.since as u64 { continue; }
                b.issued = true;
                if let Some(e) = &error {
                    for &id in &b.users { self.failed.entry(id).or_insert_with(|| e.clone()); }
                    self.bytes.remove(&(v,off));
                }
            }
        }
    }

    // Evaluate the description directly on file contents. Optional failures
    // have one meaning, independent of the order the core resolves the DAG.
    pub fn eval(&self, c: &Case, id: Id) -> Result<u64,Error> {
        let id = self.work(id);
        let s = c.get(id);
        if let Some(e) = self.failed.get(&id) { return Err(e.clone()); }
        let mut args = vec![];
        for &(dep,required) in &s.inputs {
            let value = self.eval(c,dep);
            args.push(if required { Some(value?) } else { value.ok() });
        }
        let bytes = s.spans.iter().flat_map(|(v,r)| r.clone().map(move |x| byte(*v as u32,x)));
        Ok(combine(s.key,c.n-s.skip,args.into_iter(),bytes))
    }

    pub fn report(&mut self, c: &Case, id: Id, got: Result<&Value,&Fault<Test>>) {
        if self.show { eprintln!("made {id:?} {:?}, expected {:?}",got.map(number),self.eval(c,id)); }
        if got.map(number).map_err(Error::from) != self.eval(c,id) { self.bad("wrong slot"); }
    }

    pub fn run(&mut self, c: &Case, id: Id, input: &Inputs<'_,Test>) {
        let s = c.get(id);
        let n = input.bytes.len();
        if !self.calls.insert((s.key,n)) { self.bad("duplicate recipe"); }
        if n > s.spans.len()-s.more && !self.calls.contains(&(s.key,n-1)) { self.bad("skipped More"); }
        if input.rows != (0..c.n) || *input.under != s.under(c.n)
            || !(s.spans.len()-s.more..=s.spans.len()).contains(&n) || input.values.len()!=s.inputs.len() {
            self.bad("wrong arguments");
        }
        // Whoever makes shared work reads what its first asker was bound to.
        for (value,&(dep,required)) in input.values.iter().zip(&c.get(self.work(id)).inputs) {
            if value.map(number) != self.eval(c,dep).ok() || required && value.is_none() { self.bad("wrong input"); }
        }
        for (actual,(v,r)) in input.bytes.iter().zip(&s.spans) {
            if !actual.iter().copied().eq(r.clone().map(|x| byte(*v as u32,x))) { self.bad("wrong bytes"); }
        }
        if n == s.spans.len() { self.finished.insert(s.key); }
    }

    fn expected(&self, c: &Case, row: u64) -> Result<(Rows,u64),Error> {
        let v = c.visit(&(row..row+1));
        if v.fail { return Err(Error::Code(100+row as u32)); }
        self.eval(c,v.emit.unwrap()).map(|n| (Rows::all(row..row+u64::from(!v.empty)),n))
    }

    pub fn take(&mut self, c: &Case, item: Result<Batch<Test>,Fault<Test>>) {
        // A failed slot is a region result. The host stops consuming there.
        // Ask::Fail, Lost and cancellation are terminal on the wire.
        if self.withdraw { return; }
        if self.stop { self.bad("output after end"); }
        if let Err(Fault::Stuck(_,rule)) = &item {
            self.bad(rule);
            self.stop = true;
            return;
        }
        let answer = item.as_ref().map(|b| (b.rows.clone(),number(&b.value))).map_err(Error::from);
        if self.show { eprintln!("take {answer:?}"); }
        let interrupted = match &answer {
            Err(Error::Code(1)) => self.cancelled,
            Err(Error::Lost) => self.panic,
            _ => false,
        };
        if interrupted { self.stop = true; return; }
        let mut remaining = (0..c.n).filter(|i| !self.delivered.contains(i));
        let Some(row) = remaining.find(|&row| c.ordered || self.expected(c,row)==answer)
            else { return self.bad("unexpected batch") };
        let expected = self.expected(c,row);
        if answer != expected {
            self.bad(match &item {
                Err(Fault::Stuck(_,rule)) => rule,
                _ => "wrong batch or failure",
            });
        }
        self.delivered.insert(row);
        if item.is_err() {
            self.stop = true;
            self.withdraw = !c.visit(&(row..row+1)).fail;
        }
    }

    pub fn complete(&mut self, c: &Case) {
        if !self.withdraw && !self.stop && self.delivered.len() != c.n as usize { self.bad("missing output"); }
    }

    // Allow eight more regions per worker and device slot after the
    // first submission. No number of rows or regions enters the bound.
    pub fn stalled(&mut self, c: &Case) {
        let extra = self.begun.len() - self.before_stall.unwrap_or(0);
        if self.show { eprintln!("started {extra} more while stalled"); }
        if extra > 8*(c.workers+c.slots) { self.bad("unbounded admission"); }
    }

    pub fn held(&mut self, c: &Case, held: scandal_next_core::seam::serial::Held) {
        // Stepped counts only entries in open scopes, excluding its output queue.
        let values: usize = self.values.iter().filter(|(_,_,id)| self.live(c,*id)).map(|v| v.1).sum();
        let bytes: u64 = self.buffers.iter().filter(|(w,_,_)| w.strong_count()>0).map(|(_,_,r)| r.end-r.start).sum();
        if values != held.values || bytes != held.bytes { self.bad("held imbalance"); }
    }

    pub fn credit(&mut self, c: &Case, air: &[(Read,u8)], bank: &scandal_next_core::Bank<Test>, idle: bool, ended: bool) {
        let (drawn,taken) = (bank.drawn(),bank.taken());
        if idle { self.sweep(c); }
        if idle && !ended && c.ordered && taken < c.slots && !air.is_empty()
            && let Some(head) = (0..c.n).find(|r| !self.closed.contains(r)) {
            // With spare capacity a parked head must have a possible
            // dependency on a flight. An unrelated landing cannot be needed.
            let end = self.cuts.range(head+1..).next().copied().unwrap_or(c.n);
            let waiting = air.iter().any(|(read,v)| read.span().bytes.clone().any(|x|
                self.bytes.get(&(*v,x)).is_some_and(|b|
                    b.users.iter().any(|&id| self.serves(c,id,&(head..end))))));
            if !waiting { self.bad("head stranded"); }
        }
        let flights: usize = air.iter().map(|(r,_)| r.span().len() as usize).sum();
        let values: usize = self.values.iter().filter(|(w,_,_)| w.strong_count()>0).map(|v| v.1).sum();
        let mut bytes = 0;
        for (w,v,r) in &self.buffers {
            if w.strong_count() == 0 { continue; }
            bytes += (r.end-r.start) as usize;
            if idle && !r.clone().any(|x| self.bytes.contains_key(&(*v,x))) {
                if self.show { eprintln!("unclaimed rev {v} {r:?}"); }
                self.errors.insert("unclaimed bytes");
            }
        }
        if self.show && idle { eprintln!("idle {taken} slots, {drawn} drawn, {bytes} bytes, {values} values, {flights} flying, {} regions started",self.begun.len()); }
        if taken != air.len() || taken > c.slots { self.bad("slot imbalance"); }
        if drawn != flights+values+bytes {
            if self.show { eprintln!("drawn {drawn}, expected {flights} + {values} + {bytes}"); }
            self.bad("credit imbalance");
        }
        if ended && (drawn != 0 || taken != 0 || bytes+values != 0) { self.bad("credit at end"); }
    }
}

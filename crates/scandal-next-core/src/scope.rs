//! A token owns its runnable slots. Only landings and slots inherited across a
//! cut need synchronization. The host owns every queue and supplies the clock.
use std::mem;
use std::ops::Range;
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, OnceLock};

#[cfg(all(loom, feature = "loom"))]
mod publication;
#[cfg(all(loom, feature = "loom"))]
use publication::OnceLock;
use smallvec::SmallVec;

use crate::Counted;
use crate::seam::{Ask, Batch, Failure, Frontier, Input, Inputs, Kinds, Made, Standings, Region,
    Scope, Selection, Span, Step, Value, Work};

mod local;
use local::{Block, Held, State};
use shared::Claim;
mod shared;
#[cfg(test)]
mod tests;

/// Queue operations are always called outside locks. A read must return its waiter exactly once.
pub trait Sink<K: Kinds, F: Send, R: Send>: Standings {
    fn request(&mut self, span: Span, first: u64, waiter: Waiter<K, F, R>);
    fn wake(&mut self, token: Token<K, F, R>);
    fn cut(&mut self, rows: R, at: u64) -> (R, R);
    fn explore(&mut self, token: Token<K, F, R>);
    fn finish(&mut self, rows: R, batch: Result<Option<Batch<K>>, Failure<K>>);
    fn now(&self) -> u64;
}

// A local sequence between shared publications. Only shared makers
// increment the epoch. Private work never writes a contended counter.
type Stamp = (usize,usize);

type Answer<K> = Result<Value, Failure<K>>;
type Mail<K,F,R> = Arc<Mutex<Inbox<K,F,R>>>;
type List<K,F,R> = Mutex<Vec<Subscriber<K,F,R>>>;
type Shared<K,F,R> = Arc<Block<K,F,R>>;

struct Inbox<K: Kinds,F: Send,R: Send> {
    seat: Option<Run<K,F,R>>,
    // None after the owner has finished. Late arrivals release their bytes immediately.
    pending: Option<SmallVec<[Message<K>; 2]>>,
}

enum Message<K: Kinds> {
    Bytes(usize, usize, Result<K::Bytes,Failure<K>>),
    Made(usize, u64, Stamp),
}

struct Subscriber<K: Kinds,F: Send,R: Send> {
    mail: Mail<K,F,R>,
    slot: usize,
}

/// The waiter carries both the slot and the ordinal of the bytes in the recipe.
#[must_use]
pub struct Waiter<K: Kinds,F: Send,R: Send> {
    to: Subscriber<K,F,R>,
    part: usize,
}

impl<K: Kinds,F: Send,R: Send> Waiter<K,F,R> {
    pub fn land(self, bytes: Result<K::Bytes,Failure<K>>, sink: &mut impl Sink<K,F,R>) {
        self.to.send(Message::Bytes(self.to.slot,self.part,bytes),sink);
    }
}

impl<K: Kinds,F: Send,R: Send> Subscriber<K,F,R> {
    fn send(&self, msg: Message<K>, sink: &mut impl Sink<K,F,R>) {
        let mut inbox = self.mail.lock().counted().unwrap();
        let Some(pending) = &mut inbox.pending else { return };
        pending.push(msg);
        let seat = inbox.seat.take();
        drop(inbox);
        if let Some(run) = seat {
            sink.wake(Token { run, mail: Some(self.mail.clone()) });
        }
    }
}

enum Owner<K: Kinds,F: Send,R: Send> {
    Region { region: Region, facts: F, rows: R },
    Slot { block: Shared<K,F,R>, slot: usize, listeners: Arc<List<K,F,R>> },
}

struct Run<K: Kinds,F: Send,R: Send> {
    owner: Owner<K,F,R>,
    first: u64,
    generation: usize,
    epoch: Option<Arc<AtomicUsize>>,
    serial: usize,
    held: SmallVec<[Held<K,F,R>; 2]>,
    local: Block<K,F,R>,
    ready: usize,
    made: usize,
    waiting: usize,
    bytes: Vec<Option<K::Bytes>>,
}

/// A runnable region or a shared slot. Neither tokens nor waiters can be copied.
#[must_use]
pub struct Token<K: Kinds,F: Send,R: Send> {
    run: Run<K,F,R>,
    // Kept outside Run so seating cannot make a reference cycle.
    mail: Option<Mail<K,F,R>>,
}

impl<K: Kinds,F: Send,R: Send> Token<K,F,R> {
    pub fn new(region: Region, facts: F, rows: R) -> Self {
        Self::start(region.rows.start,Owner::Region { region,facts,rows })
    }

    fn start(first: u64, owner: Owner<K,F,R>) -> Self {
        let run = Run {
            owner, first, generation: 0, epoch: None, serial: 0, held: SmallVec::new(), local: Block::new(),
            ready: 0, made: 0, waiting: 0, bytes: Vec::new(),
        };
        Self { run, mail: None }
    }

    fn subscribe(mail: &mut Option<Mail<K,F,R>>, slot: usize) -> Subscriber<K,F,R> {
        let mail = mail.get_or_insert_with(|| Arc::new(Mutex::new(Inbox {
            seat: None, pending: Some(SmallVec::new()),
        })));
        Subscriber { mail: mail.clone(), slot }
    }

    fn park(self, sink: &mut impl Sink<K,F,R>) {
        if self.run.ready != 0 || self.run.made != 0 {
            return sink.wake(self);
        }
        let mail = self.mail.as_ref().unwrap();
        let mut inbox = mail.lock().counted().unwrap();
        if inbox.pending.as_ref().unwrap().is_empty() {
            inbox.seat = Some(self.run);
        } else {
            drop(inbox);
            sink.wake(self);
        }
    }

    fn drain(&mut self, sink: &mut impl Sink<K,F,R>) {
        if let Some(mail) = &self.mail {
            let messages = mem::take(mail.lock().counted().unwrap().pending.as_mut().unwrap());
            for msg in messages {
                match msg {
                    Message::Bytes(i,part,result) => {
                        if let State::Waiting(_) = self.run.local.slots[i].state {
                            let error = result.map(|bytes| self.run.bytes[part] = Some(bytes)).err();
                            self.run.absorb(i,error);
                        }
                    }
                    Message::Made(i,ns,stamp) => self.run.report(i,ns,stamp),
                }
            }
        }
        let mut cursor = 0;
        while cursor < self.run.ready {
            let i = self.run.local.slots[cursor].ready;
            cursor += 1;
            match self.run.execute(i,sink) {
                Ok(Step::Ready(value,_)) => self.run.publish(i,Ok(value)),
                Ok(Step::More(spans)) if spans.is_empty() => {
                    let work = self.run.local.slots[i].declaration().work.clone();
                    self.run.publish(i,Err(Failure::EmptyMore(work)));
                }
                Ok(Step::More(spans)) => self.more(i,spans,sink),
                Err(error) => self.run.publish(i,Err(Failure::Format(error))),
            }
        }
        self.run.ready = 0;
    }

    fn retire(&self) {
        if let Some(mail) = &self.mail {
            let pending = mail.lock().counted().unwrap().pending.take();
            drop(pending);
        }
    }

    fn fail(self, rule: &'static str, sink: &mut impl Sink<K,F,R>) {
        self.retire();
        let Owner::Region { region,rows,.. } = self.run.owner else { unreachable!() };
        sink.finish(rows,Err(Failure::Stuck(region.rows,rule)));
    }

    /// Drain a round, then call the frontier once with just the new results.
    pub fn drive(mut self, frontier: &impl Frontier<K,Facts=F>, sink: &mut impl Sink<K,F,R>) {
        self.drain(sink);
        if matches!(self.run.owner, Owner::Slot { .. }) {
            return self.complete(sink);
        }
        if self.run.made == 0 && self.run.waiting != 0 {
            return self.park(sink);
        }
        loop {
            let run = &mut self.run;
            if run.epoch.is_some() && run.made > 1 {
                run.local.order_reports(run.made);
            }
            let Owner::Region { region,facts,.. } = &mut run.owner else { unreachable!() };
            let ask = {
                let mut made = SmallVec::<[Made<'_,K>; 12]>::with_capacity(run.made);
                for item in &run.local.slots[..run.made] {
                    let s = &run.local.slots[item.made];
                    made.push(Made { scope: s.scope, slot: s.number, value: s.result(&run.held).unwrap().as_ref(), ns: s.ns });
                }
                frontier.next(region,facts,&made,sink)
            };
            run.made = 0;
            match ask {
                Ask::Fail(error) => {
                    self.retire();
                    let Owner::Region { rows,.. } = self.run.owner else { unreachable!() };
                    return sink.finish(rows,Err(Failure::Format(error)));
                }
                Ask::Enter(scope) => {
                    if let Err(rule) = run.enter(scope) { return self.fail(rule,sink); }
                }
                Ask::Slots(list) => {
                    for (scope,slot,under) in list {
                        if let Err(rule) = self.ask(scope,slot,under,sink) {
                            return self.fail(rule,sink);
                        }
                    }
                    if self.run.waiting == 0 && self.run.made == 0 {
                        return self.fail("no outstanding ask",sink);
                    }
                    return self.park(sink);
                }
                Ask::Wait if run.waiting == 0 => return self.fail("Wait with nothing unmade",sink),
                Ask::Wait => return self.park(sink),
                Ask::Cut(at) => {
                    if !region.rows.contains(&at) || at == region.rows.start || run.waiting != 0 {
                        return self.fail("invalid cut or outstanding ask",sink);
                    }
                    return self.split(at,frontier,sink);
                }
                Ask::Close(selected,emit) => {
                    if selected.clip(&region.rows) != selected {
                        return self.fail("closed outside region",sink);
                    }

                    self.retire();
                    let batch = emit.map(|(at,i)| self.run.output(at,i)
                        .map(|value| Batch { rows: selected,value })).transpose();
                    let Owner::Region { rows,.. } = self.run.owner else { unreachable!() };
                    return sink.finish(rows,batch);
                }
            }
        }
    }
}

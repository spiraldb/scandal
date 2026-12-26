//! Byte slots hold their subscribers through the gap between two CPU turns.
//! Only the issuer visits the device gate. A landing has the slots themselves.
use super::{Cursor, Slot, DONE, AtomicUsize};
use crate::seam::{Buffer, Kinds, Name, Read, Reply, Route, Span};
use crate::{Bank, Budget, Link};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, AcqRel};

type Resume = Box<dyn FnOnce() + Send>;
pub type Input<B> = Arc<Slot<B, Resume>>;

impl<T: Clone + Send + Sync + 'static, S: Send + 'static,K:Kinds> Cursor<T,S,K> {
    /// Called inside a take. Count the blocked continuation before subscribing
    /// even one input. A synchronous hit can be the last arrival.
    fn after<B>(self: &Arc<Self>, op: T, index: usize, inputs: &[Input<B>],
                    mut want: impl FnMut(usize)) {
        if inputs.is_empty() {
            self.publish(op, index..index+1, 1);
            return
        }
        self.live.fetch_add(1, AcqRel);
        let waiting = Arc::new((op, AtomicUsize::new(inputs.len())));
        for (i, slot) in inputs.iter().enumerate() {
            let scan = self.clone();
            let waiting = waiting.clone();
            slot.require(Box::new(move || {
                if waiting.1.fetch_sub(1, AcqRel) == 1 {
                    scan.publish(waiting.0.clone(), index..index+1, 1);
                    scan.retire();
                }
            }), || want(i), |ready| ready());
        }
    }

    /// Any remaining caller can collect the partials of departed seats.
    pub fn drain(&self, seat: usize) -> S where S: Default {
        assert_eq!(self.end.load(Acquire), DONE);
        std::mem::take(&mut self.seats[seat].lock().unwrap())
    }
}

pub type Await<'a,T,B> = dyn Fn(T,usize,&[Input<B>],&mut dyn FnMut(usize)) + 'a;

impl<T: Clone + Send + Sync + 'static,S: Send + 'static,K:Kinds> crate::Worker<Arc<Cursor<T,S,K>>> {
    /// Only a live take may subscribe. Neither the publication right nor
    /// the obligation to finish is ever handed to the device or host.
    pub fn run_io(&mut self, take:impl FnOnce(&T, Range<usize>, &mut S,
        &super::Push<'_,T>, &Await<'_,T,K::Bytes>, &dyn Fn(T,usize,Input<()>)) -> Result<(),K::Error>,
        last:impl FnOnce(&T,&super::Push<'_,T>),
    ) -> std::task::Poll<Result<bool,crate::seam::Failure<K>>> {
        let (id,scan) = self.binding();
        scan.run(id,|op,r,s,push| take(op,r,s,push,
            &|next,i,inputs,start| scan.after(next,i,inputs,start),
            &|next,i,gate| scan.after(next,i,&[gate],|_|{})),last)
    }
}

type Landing<K> = Box<dyn Fn(Reply<K>) + Send + Sync>;

impl<K: Kinds> Route<K> for Landing<K> {
    fn land(self: Arc<Self>, replies: Vec<Reply<K>>) {
        for reply in replies { self(reply) }
    }
}

impl<K: Kinds> Bank<K> {
    /// The bank grants issue slots under its gate. A landing needs only the balance.
    pub fn cursor_slots(&self) -> usize { self.slots() }

    pub fn take_slots(&self, n:usize) -> usize {
        let count = n.min(self.slots()-self.taken());
        self.balance.issued.fetch_add(count,AcqRel);
        count
    }

    pub fn issue_cursors(bank: &Budget<K>, reads: Vec<(Name<'_>, Range<u64>, Vec<Input<K::Bytes>>)>,
        now: u64, first: u64, link: Arc<Link>, returned: impl Fn(Result<(),crate::seam::Failure<K>>) + Send + Sync + 'static) {
        let balance = crate::engine::lock(bank).balance.clone();
        let returned = Arc::new(returned);
        let mut jobs = Vec::with_capacity(reads.len());
        for (i, (name, bytes, slots)) in reads.into_iter().enumerate() {
            let span = Span::new(name.source(), bytes);
            let (balance, link, returned) = (balance.clone(), link.clone(), returned.clone());
            let route: Landing<K> = Box::new(move |reply| {
                let n = reply.span.len();
                link.land(n, reply.issued, reply.started, reply.now);
                balance.issued.fetch_sub(1,AcqRel);
                balance.released();
                let bytes = match reply.result { Ok(bytes) => bytes, Err(e) => return returned(Err(e)) };
                for slot in &slots {
                    let offset = reply.span.bytes.start;
                    let cut = (slot.rows.start-offset) as usize..(slot.rows.end-offset) as usize;
                    slot.land(bytes.slice(cut), |resume| resume());
                }
                returned(Ok(()));
            });
            jobs.push(Read::issue(span, name.into(), now, first+i as u64, Arc::new(route)));
        }
        Bank::submit(bank, jobs);
    }
}

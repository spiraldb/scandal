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

impl<T,S,K:Kinds> Cursor<T,S,K> {
    pub fn planning(&self) -> bool {
        #[cfg(all(loom,feature="loom"))]
        return !self.front.lock().unwrap().is_empty();
        #[cfg(not(all(loom,feature="loom")))]
        { !self.front.is_empty() }
    }

    fn defer(&self,item:(u64,T,usize)) {
        #[cfg(all(loom,feature="loom"))]
        self.front.lock().unwrap().push_back(item);
        #[cfg(not(all(loom,feature="loom")))]
        self.front.push(item);
    }

    // A planner takes the turn it admitted. The live count goes with
    // it, without a second trip through the queue of landed CPU work.
    pub(super) fn admitted(&self,allow:&impl Fn(&T,u64)->bool) -> Option<Arc<super::Run<T>>> {
        #[cfg(all(loom,feature="loom"))]
        let n = self.front.lock().unwrap().len();
        #[cfg(not(all(loom,feature="loom")))]
        let n = self.front.len();
        for _ in 0..n {
            #[cfg(all(loom,feature="loom"))]
            let (at,op,i) = self.front.lock().unwrap().pop_front()?;
            #[cfg(not(all(loom,feature="loom")))]
            let (at,op,i) = self.front.pop()?;
            if allow(&op,at) {
                return Some(Arc::new((op,i+1,1,AtomicUsize::new(i),AtomicUsize::new(1))))
            }
            self.defer((at,op,i))
        }
        None
    }
}

impl<T: Clone + Send + Sync + 'static,S: Send + 'static,K:Kinds> Cursor<T,S,K> {
    /// Called inside a take. Count the blocked continuation before subscribing
    /// even one input. A synchronous hit can be the last arrival.
    fn after<B>(self: &Arc<Self>, op: Option<T>, index: usize, inputs: &[Input<B>],
                    mut want: impl FnMut(usize)) {
        if inputs.is_empty() {
            if let Some(op) = op { self.publish(op, index..index+1, 1); }
            return
        }
        self.live.fetch_add(1, AcqRel);
        let waiting = Arc::new((op, AtomicUsize::new(inputs.len())));
        for (i, slot) in inputs.iter().enumerate() {
            let scan = self.clone();
            let waiting = waiting.clone();
            slot.require(Box::new(move || {
                if waiting.1.fetch_sub(1, AcqRel) == 1 {
                    if let Some(op) = &waiting.0 { scan.publish(op.clone(), index..index+1, 1); }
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

pub type Await<'a,T,B> = dyn Fn(Option<T>,usize,&[Input<B>],&mut dyn FnMut(usize)) + 'a;

impl<T: Clone + Send + Sync + 'static,S: Send + 'static,K:Kinds> crate::Worker<Arc<Cursor<T,S,K>>> {
    /// Only a live take may subscribe. Neither the publication right nor
    /// the obligation to finish is ever handed to the device or host.
    pub fn run_io(&mut self, admit:impl Fn(&T,u64)->bool, take:impl FnOnce(&T, Range<usize>, &mut S,
        &super::Push<'_,T>, &Await<'_,T,K::Bytes>, &dyn Fn(T,usize,u64)) -> Result<(),K::Error>,
        last:impl FnOnce(&T,&super::Push<'_,T>),
    ) -> std::task::Poll<Result<bool,crate::seam::Failure<K>>> {
        let (id,scan) = self.binding();
        scan.run(id,admit,|op,r,s,push| take(op,r,s,push,
            &|next,i,inputs,start| scan.after(next,i,inputs,start),
            &|next,i,at| {
                scan.live.fetch_add(1,AcqRel);
                scan.defer((at,next,i));
                scan.wake(false);
            }),last)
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

    /// Reserve and issue together. Recheck after registering the
    /// doorbell since landings need no bank lock.
    pub fn issue_cursors<'a>(bank: &Budget<K>, mut reads: Vec<(Name<'a>, Range<u64>, Vec<Input<K::Bytes>>)>,
        now:u64, link:Arc<Link>, wake:&Arc<dyn Fn()+Send+Sync>, parked:&std::sync::atomic::AtomicBool,
        issuing:impl FnOnce(usize,u64)->u64,
        returned:impl Fn(Result<(),crate::seam::Failure<K>>) + Send + Sync + 'static)
        -> Vec<(Name<'a>, Range<u64>, Vec<Input<K::Bytes>>)> {
        let (balance,n) = {
            let b = crate::engine::lock(bank);
            if b.full() {
                parked.store(true, std::sync::atomic::Ordering::Release);
                b.on_release(wake);
                if b.full() { return reads }
                parked.store(false, std::sync::atomic::Ordering::Release);
            }
            let n = reads.len().min(b.slots()-b.taken());
            b.balance.issued.fetch_add(n,AcqRel);
            (b.balance.clone(),n)
        };
        let rest = reads.split_off(n);
        let first = issuing(n,reads.iter().map(|(_,r,_)|r.end-r.start).sum());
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
        rest
    }
}

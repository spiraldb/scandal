//! Byte slots hold their subscribers through the gap between two CPU turns.
//! A landing has the slots themselves.
use super::{Cursor, Slot, DONE, AtomicUsize};
use crate::seam::Kinds;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, AcqRel};

pub struct Resume {
    from:u64,
    action:Option<Box<dyn FnOnce(bool)+Send>>,
}

impl Resume {
    pub fn landed(mut self) { if let Some(f) = self.action.take() { f(true) } }
}

impl Drop for Resume {
    fn drop(&mut self) { if let Some(f) = self.action.take() { f(false) } }
}

// A cancelled maker already in flight keeps its place until completion or return.
// A new, earlier subscriber can still use that flight.
impl<B> Slot<B,Resume> {
    pub fn prune(&self,end:u64,flying:bool) -> bool {
        let mut users = self.users.lock().unwrap();
        let mut live = false;
        for user in users.iter_mut() {
            if user.from<end { live = true }
            else if let Some(cancel) = user.action.take() { cancel(false) }
        }
        if !live && !flying { users.clear() }
        live
    }

    /// A speculative miss with no remaining continuation is retried on demand.
    pub fn required(&self,end:u64) -> bool {
        let mut users = self.users.lock().unwrap();
        if users.iter().any(|u|u.from<end && u.action.is_some()) { return true }
        for mut u in users.drain(..) { if let Some(cancel) = u.action.take() { cancel(false) } }
        false
    }
}
pub type Input<B> = Arc<Slot<B, Resume>>;

impl<T: Clone + Send + Sync + 'static, S: Send + 'static,K:Kinds> Cursor<T,S,K> {
    /// Called inside a take. Count the blocked continuation before subscribing
    /// even one input. A synchronous hit can be the last arrival.
    fn after<B>(self: &Arc<Self>, op: Option<T>, index: usize, from:u64, inputs: &[Input<B>],
                    mut want: impl FnMut(usize)) {
        if inputs.is_empty() {
            if let Some(op) = op { self.publish(op, index..index+1, 1); }
            return
        }
        let Some(op) = op else {
            for (i,slot) in inputs.iter().enumerate() {
                slot.require(Resume { from,action:None },|| want(i),Resume::landed);
            }
            return
        };
        self.live.fetch_add(1, AcqRel);
        let waiting = Arc::new((op, AtomicUsize::new(inputs.len())));
        for (i, slot) in inputs.iter().enumerate() {
            let scan = self.clone();
            let waiting = waiting.clone();
            slot.require(Resume { from,action:Some(Box::new(move |landed| {
                if !landed {
                    if waiting.1.swap(0,AcqRel)!=0 { scan.retire() }
                } else if waiting.1.fetch_update(AcqRel,Acquire,|n|n.checked_sub(1))==Ok(1) {
                    scan.publish(waiting.0.clone(), index..index+1, 1);
                    scan.retire();
                }
            })) }, || want(i), Resume::landed);
        }
    }

    /// Any remaining caller can collect the partials of departed seats.
    pub fn drain(&self, seat: usize) -> S where S: Default {
        assert_eq!(self.end.load(Acquire), DONE);
        std::mem::take(&mut self.seats[seat].lock().unwrap())
    }
}

pub type Await<'a,T,B> = dyn Fn(Option<T>,usize,u64,&[Input<B>],&mut dyn FnMut(usize)) + 'a;

impl<T: Clone + Send + Sync + 'static,S: Send + 'static,K:Kinds> crate::Worker<Arc<Cursor<T,S,K>>> {
    /// Before a caller goes away without having looked for work. A ring for this seat
    /// must not wait until it comes back, so another one gets it.
    pub fn leave(&mut self) {
        let (id,scan) = (self.id,&self.scan);
        let bits = usize::BITS as usize;
        scan.armed[id/bits].fetch_and(!(1usize<<(id%bits)),AcqRel);
        if scan.available() { scan.wake(false); }
    }

    /// Only a live take may subscribe. Neither the publication right nor
    /// the obligation to finish is ever handed to the device or host.
    pub fn run_io(&mut self, take:impl FnOnce(&T, Range<usize>, &mut S,
        &super::Push<'_,T>, &Await<'_,T,K::Bytes>, &dyn Fn(T,usize,Input<()>)) -> Result<(),K::Error>,
        last:impl FnOnce(&T,&super::Push<'_,T>),
    ) -> std::task::Poll<Result<bool,crate::seam::Failure<K>>> {
        let (id,scan) = (self.id,&self.scan);
        scan.run(id,|op,r,s,push| take(op,r,s,push,
            &|next,i,from,inputs,start| scan.after(next,i,from,inputs,start),
            &|next,i,gate| scan.after(Some(next),i,0,&[gate],|_|{})),last)
    }
}

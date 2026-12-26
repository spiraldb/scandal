//! Byte slots hold their subscribers through the gap between two CPU turns.
//! Only the issuer visits the device gate. A landing has the slots themselves.
use super::{Cursor, Slot, DONE};
use crate::seam::{Buffer, Kinds, Name, Read, Reply, Route, Span};
use crate::{Bank, Budget, Link};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::{Acquire, AcqRel}};

type Resume = Box<dyn FnOnce() + Send>;
pub type Input<B> = Arc<Slot<B, Resume>>;

impl<T: Clone + Send + Sync + 'static, S: Send + 'static> Cursor<T,S> {
    /// Called inside a take. Count the blocked continuation before subscribing
    /// even one input. A synchronous hit can be the last arrival.
    pub fn after<B>(self: &Arc<Self>, op: T, index: usize, inputs: &[Input<B>],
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
                    if scan.live.fetch_sub(1, AcqRel) == 1 { scan.close(DONE) }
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

type Landing<K> = Box<dyn Fn(Reply<K>) + Send + Sync>;

impl<K: Kinds> Route<K> for Landing<K> {
    fn land(self: Arc<Self>, replies: Vec<Reply<K>>) {
        for reply in replies { self(reply) }
    }
}

impl<K: Kinds> Bank<K> {
    /// A cursor uses the same device and clock as a frontier. The caller
    /// keeps a flight window and submits a wave from all outstanding wants.
    pub fn cursor_slots(&self) -> usize { self.slots() }

    pub fn issue_cursors(bank: &Budget<K>, reads: Vec<(Name<'_>, Range<u64>, Vec<Input<K::Bytes>>)>,
        now: u64, first: u64, link: Arc<Link>, returned: impl Fn(bool) + Send + Sync + 'static) {
        let balance = crate::engine::lock(bank).balance.clone();
        let returned = Arc::new(returned);
        let mut jobs = Vec::with_capacity(reads.len());
        for (i, (name, bytes, slots)) in reads.into_iter().enumerate() {
            let span = Span::new(name.source(), bytes);
            let (balance, link, returned) = (balance.clone(), link.clone(), returned.clone());
            balance.draw(span.len() as usize);
            let route: Landing<K> = Box::new(move |reply| {
                let n = reply.span.len();
                link.land(n, reply.issued, reply.started, reply.now);
                balance.give(n as usize);
                let Ok(bytes) = reply.result else { return returned(false) };
                for slot in &slots {
                    let offset = reply.span.bytes.start;
                    let cut = (slot.rows.start-offset) as usize..(slot.rows.end-offset) as usize;
                    slot.land(bytes.slice(cut), |resume| resume());
                }
                returned(true);
            });
            jobs.push(Read::issue(span, name.into(), now, first+i as u64, Arc::new(route)));
        }
        Bank::submit(bank, jobs);
    }
}

//! A lease owns the unspent part. Values share their original debit,
//! including across cuts, queued output and cancellation.
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire,Relaxed,Release};
use crate::bank::{AtomicUsize,Balance};

#[cfg(feature="counts")]
use std::sync::atomic::AtomicU64;

const CLOSED:usize = usize::MAX;

pub(super) struct Returns {
    bank: Arc<Balance>,
    local: AtomicUsize,
}

enum Owner {
    Step(Arc<Returns>),
    Bank(Arc<Balance>),
}

pub(super) struct Charge(Owner, pub usize, Box<[Arc<Charge>]>, #[cfg(feature="counts")] bool);

impl Charge {
    fn retained(parts: &[Arc<Self>]) -> usize {
        parts.iter().map(|p| p.1).sum()
    }

    #[cfg(feature="counts")]
    pub(super) fn exclusive(&self) -> usize {
        self.1.saturating_sub(Self::retained(&self.2)) + self.2.iter()
            .filter(|p| Arc::strong_count(p) == 1).map(|p| p.exclusive()).sum::<usize>()
    }

    pub fn direct(bank:&Arc<Balance>, n:usize, _bytes:bool) -> Self {
        Self(Owner::Bank(bank.clone()),n,Box::default(),#[cfg(feature="counts")] _bytes)
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let own = self.1.saturating_sub(Self::retained(&self.2));
        if own == 0 { return }
        let bank = match &self.0 {
            Owner::Step(r) => {
                // Exactly one side of the closing swap receives this drop.
                let mut n = r.local.load(Acquire);
                while n != CLOSED {
                    match r.local.compare_exchange_weak(n,n+own,Relaxed,Acquire) {
                        Ok(_) => return,
                        Err(actual) => n = actual,
                    }
                }
                &r.bank
            }
            Owner::Bank(bank) => bank,
        };
        #[cfg(feature="counts")]
        if self.3 { bank.bytes.fetch_sub(own,Relaxed); }
        bank.give(own);
    }
}

pub(super) struct Grant<'a> {
    bank: &'a Arc<Balance>,
    #[cfg(feature="counts")]
    peak: Option<&'a AtomicU64>,
    pub reserved: usize,
    spent: usize,
    returns: Option<Arc<Returns>>,
}

impl<'a> Grant<'a> {
    pub fn new(bank:&'a Arc<Balance>, n:usize, #[cfg(feature="counts")] peak:Option<&'a AtomicU64>) -> Self {
        let grant = Self { bank, reserved:n, spent:0, returns:None, #[cfg(feature="counts")] peak };
        if n > 0 { grant.draw(n); }
        grant
    }

    fn draw(&self,n:usize) {
        let _total = self.bank.draw(n);
        #[cfg(feature="counts")]
        if let Some(peak) = self.peak { peak.fetch_max(_total as u64,Relaxed); }
    }

    pub fn debit(&mut self, n:usize) -> Option<Arc<Charge>> {
        self.composite(n,Vec::new())
    }

    // A packed output keeps its input charges. Draw only the additional
    // bytes, and return that same difference when the output goes.
    pub fn composite(&mut self, n:usize, parts:Vec<Arc<Charge>>) -> Option<Arc<Charge>> {
        if n == 0 && parts.is_empty() { return None }
        self.spent += n.saturating_sub(Charge::retained(&parts));
        let r = self.returns.get_or_insert_with(|| Arc::new(Returns {
            bank:self.bank.clone(), local:AtomicUsize::new(0),
        }));
        Some(Arc::new(Charge(Owner::Step(r.clone()),n,parts.into(),#[cfg(feature="counts")] false)))
    }

    pub fn exhausted(&self) -> bool { self.spent >= self.reserved }

    // An opaque recipe can report more than we could reserve. Account
    // for its debt before publishing it or calling another recipe.
    pub fn debt(&self) -> bool { self.spent > self.reserved }

    // A More can continue on this worker. Settle the balance now, but
    // keep collecting private drops until the step really ends.
    pub fn settle(&mut self) { self.flush(0); }

    pub fn park(&mut self) -> Option<Arc<Returns>> {
        self.flush(CLOSED);
        self.returns.take()
    }

    pub fn resume(&mut self, returns:Option<Arc<Returns>>) {
        if let Some(r) = &returns { r.local.store(0,Release); }
        self.returns = returns;
    }

    fn flush(&mut self, next:usize) {
        let spent = std::mem::take(&mut self.spent);
        let grant = std::mem::take(&mut self.reserved);
        // Cover debt before a racing last drop can refund it directly.
        if spent > grant { self.draw(spent-grant); }
        let returned = self.returns.as_ref().map_or(0,|r| r.local.swap(next,Release));
        let unused = grant.saturating_sub(spent)+returned;
        if unused > 0 { self.bank.give(unused); }
    }
}

impl Drop for Grant<'_> {
    fn drop(&mut self) { self.flush(CLOSED); }
}

#[cfg(all(test,loom,feature="loom"))]
#[test]
fn loom_close_against_last_alias() {
    loom::model(|| {
        let bank = crate::Bank::<crate::toy::Toy>::new(16,1,|_| unreachable!());
        let mut grant = Grant::new(&bank.balance,8,#[cfg(feature="counts")] None);
        let shared = grant.debit(7).unwrap();
        let alias = shared.clone();
        drop(shared);
        let private = grant.debit(9);
        let last = loom::thread::spawn(move || drop(alias));
        drop(private);
        drop(grant);
        assert!(matches!(bank.drawn(),0|7));
        last.join().unwrap();
        assert_eq!(bank.drawn(),0);
    });
}

#[cfg(all(test,not(loom)))]
#[test]
fn more_keeps_the_local_refund_path_without_spare_credit() {
    let bank = crate::Bank::<crate::toy::Toy>::new(4096,1,|_| unreachable!());
    let mut grant = Grant::new(&bank.balance,4096,#[cfg(feature="counts")] None);
    let values:Vec<_> = (0..105).map(|_|grant.debit(2)).collect();
    grant.settle();
    assert_eq!(bank.drawn(),210);
    drop(values);
    assert_eq!(bank.drawn(),210,"returned a private debit during the step");
    drop(grant);
    assert_eq!(bank.drawn(),0);
}

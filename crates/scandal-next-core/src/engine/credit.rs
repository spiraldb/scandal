//! A lease owns the unspent part. Values share their original debit,
//! including across cuts, queued output and cancellation.
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire,Relaxed,Release};
use crate::bank::{AtomicUsize,Balance};

const CLOSED:usize = usize::MAX;

pub(super) struct Returns {
    bank: Arc<Balance>,
    local: AtomicUsize,
}

enum Owner {
    Step(Arc<Returns>),
    Bank(Arc<Balance>),
}

pub(super) struct Charge(Owner, pub usize, #[cfg(feature="counts")] bool);

impl Charge {
    pub fn direct(bank:&Arc<Balance>, n:usize, _bytes:bool) -> Self {
        Self(Owner::Bank(bank.clone()),n,#[cfg(feature="counts")] _bytes)
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.1 == 0 { return }
        let bank = match &self.0 {
            Owner::Step(r) => {
                // Exactly one side of the closing swap receives this drop.
                let mut n = r.local.load(Acquire);
                while n != CLOSED {
                    match r.local.compare_exchange_weak(n,n+self.1,Relaxed,Acquire) {
                        Ok(_) => return,
                        Err(actual) => n = actual,
                    }
                }
                &r.bank
            }
            Owner::Bank(bank) => bank,
        };
        #[cfg(feature="counts")]
        if self.2 { bank.bytes.fetch_sub(self.1,Relaxed); }
        bank.give(self.1);
    }
}

pub(super) struct Grant {
    bank: Arc<Balance>,
    pub reserved: usize,
    spent: usize,
    returns: Option<Arc<Returns>>,
}

impl Grant {
    pub fn new(bank:&Arc<Balance>, n:usize) -> Self {
        if n > 0 { bank.draw(n); }
        Self { bank:bank.clone(), reserved:n, spent:0, returns:None }
    }

    pub fn debit(&mut self, n:usize) -> Option<Arc<Charge>> {
        if n == 0 { return None }
        self.spent += n;
        let r = self.returns.get_or_insert_with(|| Arc::new(Returns {
            bank:self.bank.clone(), local:AtomicUsize::new(0),
        }));
        Some(Arc::new(Charge(Owner::Step(r.clone()),n,#[cfg(feature="counts")] false)))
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
        if spent > grant { self.bank.draw(spent-grant); }
        let returned = self.returns.as_ref().map_or(0,|r| r.local.swap(next,Release));
        let unused = grant.saturating_sub(spent)+returned;
        if unused > 0 { self.bank.give(unused); }
    }
}

impl Drop for Grant {
    fn drop(&mut self) { self.flush(CLOSED); }
}

#[cfg(all(test,loom,feature="loom"))]
#[test]
fn loom_close_against_last_alias() {
    loom::model(|| {
        let bank = crate::Bank::<crate::toy::Toy>::new(16,1,|_| unreachable!());
        let mut grant = Grant::new(&bank.balance,8);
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
    let mut grant = Grant::new(&bank.balance,4096);
    let values:Vec<_> = (0..105).map(|_|grant.debit(2)).collect();
    grant.settle();
    assert_eq!(bank.drawn(),210);
    drop(values);
    assert_eq!(bank.drawn(),210,"returned a private debit during the step");
    drop(grant);
    assert_eq!(bank.drawn(),0);
}

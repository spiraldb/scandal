//! A bank shared by host scans. Only one head can borrow until it
//! hands off, repays the debt or leaves. Returns wake outside the lock.
use std::collections::BTreeMap;
use std::sync::{Arc,Mutex,Weak};

type Wake = dyn Fn() + Send + Sync;
#[derive(Default)]
struct Book {
    drawn:usize,
    peak:usize,
    borrower:Option<Weak<Wake>>,
    waiting:Vec<Weak<Wake>>,
    // Within a scan, slices of a live buffer inherit its charge.
    buffers:BTreeMap<(usize,usize),(usize,Weak<Charge>)>,
}

pub struct Memory {
    total:usize,
    book:Mutex<Book>,
}

pub struct Charge {
    bank:Arc<Memory>,
    owner:usize,
    bytes:usize,
    start:Option<usize>,
}

impl Book {
    fn add(&mut self,bytes:usize) {
        self.drawn += bytes;
        self.peak = self.peak.max(self.drawn);
    }
    fn wake(&mut self) -> Vec<Weak<Wake>> { std::mem::take(&mut self.waiting) }
}

fn wake(waiters:Vec<Weak<Wake>>) {
    for w in waiters { if let Some(f) = w.upgrade() { f() } }
}

impl Memory {
    pub fn new(total:usize) -> Arc<Self> {
        Arc::new(Self { total,book:Mutex::default() })
    }

    /// One live bank per host pool. The host identifies its pool by
    /// a stable address across scans. Keep only weak references here.
    pub fn shared(pool:usize,total:usize) -> Arc<Self> {
        static POOLS: Mutex<Vec<(usize,Weak<Memory>)>> = Mutex::new(Vec::new());
        let mut pools = POOLS.lock().unwrap();
        pools.retain(|(_,bank)|bank.strong_count()!=0);
        if let Some(bank) = pools.iter().find_map(|(id,w)|(*id==pool).then(||w.upgrade()).flatten()) {
            return bank
        }
        let bank = Self::new(total);
        pools.push((pool,Arc::downgrade(&bank)));
        bank
    }

    pub fn drawn(&self) -> usize { self.book.lock().unwrap().drawn }
    pub fn peak(&self) -> usize { self.book.lock().unwrap().peak }
    pub fn debt(&self) -> usize { self.drawn().saturating_sub(self.total) }
    pub fn available(&self) -> usize { self.total.saturating_sub(self.drawn()) }

    /// A refusal and registration are indivisible. The callbacks only
    /// transfer local work, never calling back into this bank.
    pub fn take(self:&Arc<Self>,bytes:usize,head:bool,owner:&Arc<Wake>,
                park:impl FnOnce()) -> Option<Charge> {
        let mut b = self.book.lock().unwrap();
        if bytes > self.total.saturating_sub(b.drawn) {
            let id = Arc::downgrade(owner);
            if !head || b.borrower.as_ref().is_some_and(|w|w.strong_count()!=0 && !w.ptr_eq(&id)) {
                park();
                if !b.waiting.iter().any(|w|w.ptr_eq(&id)) { b.waiting.push(id) }
                return None
            }
            b.borrower = Some(id);
        }
        b.add(bytes);
        Some(Charge { bank:self.clone(),owner:Arc::as_ptr(owner).cast::<()>() as usize,bytes,start:None })
    }

    pub fn handoff(&self,owner:&Arc<Wake>) {
        let mut b = self.book.lock().unwrap();
        if b.borrower.as_ref().is_some_and(|w|w.ptr_eq(&Arc::downgrade(owner))) {
            b.borrower = None;
            let waiters = b.wake();
            drop(b);
            wake(waiters)
        }
    }
}

impl Charge {
    /// Growing a read can never use the head exception.
    pub fn extend(&mut self,extra:usize) -> bool {
        if extra==0 { return true }
        let mut b = self.bank.book.lock().unwrap();
        if extra>self.bank.total.saturating_sub(b.drawn) { return false }
        b.add(extra);
        self.bytes += extra;
        true
    }

    fn bind(mut self,b:&mut Book,start:usize) -> Arc<Self> {
        self.start = Some(start);
        let value = Arc::new(self);
        b.buffers.insert((value.owner,start),(start+value.bytes,Arc::downgrade(&value)));
        value
    }

    /// The whole physical read stays with its backing, including gaps.
    pub fn read(self,start:usize) -> Arc<Self> {
        let bank = self.bank.clone();
        self.bind(&mut bank.book.lock().unwrap(),start)
    }

    /// Replace the estimate with the buffers actually retained. Each
    /// new buffer can outlive its siblings. Queue entries do this too.
    pub fn retain(mut self,ranges:impl IntoIterator<Item=(usize,usize)>) -> (usize,Vec<Arc<Self>>) {
        let mut held = vec![];
        let mut b = self.bank.book.lock().unwrap();
        let estimate = std::mem::take(&mut self.bytes);
        b.drawn -= estimate;
        let mut made = 0;
        for (start,len) in ranges {
            if len==0 { continue }
            if let Some((_,(end,w))) = b.buffers.range((self.owner,0)..=(self.owner,start)).next_back()
                && start+len<=*end && let Some(existing) = w.upgrade() {
                held.push(existing);
                continue
            }
            let new = Charge { bank:self.bank.clone(),owner:self.owner,bytes:len,start:None };
            made += len;
            b.add(len);
            held.push(new.bind(&mut b,start));
        }
        if made<estimate {
            let waiters = self.bank.refund(&mut b,0);
            drop(b);
            wake(waiters);
        }
        (made,held)
    }
}

impl Memory {
    fn refund(&self,b:&mut Book,n:usize) -> Vec<Weak<Wake>> {
        b.drawn -= n;
        if b.drawn<=self.total { b.borrower = None }
        b.wake()
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes==0 { return }
        let mut b = self.bank.book.lock().unwrap();
        if let Some(start) = self.start {
            let key = (self.owner,start);
            if b.buffers.get(&key).is_some_and(|(_,w)|std::ptr::eq(w.as_ptr(),self)) {
                b.buffers.remove(&key);
            }
        }
        let waiters = self.bank.refund(&mut b,self.bytes);
        drop(b);
        wake(waiters)
    }
}

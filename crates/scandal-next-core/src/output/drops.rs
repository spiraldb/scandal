//! A selection can carry the last reference to charged storage.
use super::*;
use std::cell::{Cell,RefCell};
use std::sync::Weak;
use super::super::Shared;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Charged(Mask);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Storage;

impl Kinds for Storage {
    type Selection = Charged;
    type Bytes = Arc<[u8]>;
    type Error = Charged;
}

thread_local! {
    static OWNER: RefCell<Weak<Shared<Storage,Stored>>> = const { RefCell::new(Weak::new()) };
    static HELD: Cell<bool> = const { Cell::new(false) };
}

impl Drop for Charged {
    fn drop(&mut self) {
        OWNER.with_borrow(|w| {
            if let Some(s) = w.upgrade() && s.locked() { HELD.set(true); }
        });
    }
}

impl Selection for Charged {
    fn all(rows: Range<u64>) -> Self { Self(Mask::all(rows)) }
    fn count(&self) -> u64 { self.0.count() }
    fn first(&self, n: u64) -> Self { Self(self.0.first(n)) }
    fn clip(&self, r: &Range<u64>) -> Self { Self(self.0.clip(r)) }
    fn meets(&self, r: &Range<u64>) -> bool { self.0.meets(r) }
    fn and(&self, b: &Self) -> Self { Self(self.0.and(&b.0)) }
}

struct Stored(Rows<Storage,Stored>);
impl Token<Storage> for Stored {
    fn rows(&self) -> &Rows<Storage,Stored> { &self.0 }
}

#[test]
fn narrowing_releases_old_storage_outside_output() {
    for limit in [None,Some(1)] {
        let (o,r) = Output::<Storage,Stored>::open(0..8,true,limit.map(|rows| Limit { rows, prefix: |v,_| v.clone() }),8,Arc::default());
        OWNER.set(Arc::downgrade(&o.shared));
        let mut p = o.packet();
        let (a,b) = r.unwrap().split(4,&mut p).unwrap();
        b.finish(Ok(Some(Batch { rows: Charged::all(4..8), value: Value::new(1) })),&mut p);
        p.flush();
        if limit.is_none() { o.tighten(Charged(Mask(0x33))); }
        a.finish(Ok(Some(Batch { rows: Charged::all(0..4), value: Value::new(2) })),&mut p);
        p.flush();
        let Ready(items) = o.drain() else { panic!() };
        assert!(items.count() > 0);
        assert!(o.ended() && !HELD.get());
    }
}

#[test]
fn late_cancel_releases_error_outside_output() {
    let (o,r) = Output::<Storage,Stored>::open(0..8,true,None,8,Arc::default());
    OWNER.set(Arc::downgrade(&o.shared));
    drop(r);
    o.cancel(Failure::Format(Charged(Mask(1))));
    assert!(!HELD.get());
}

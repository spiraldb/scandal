use std::ops::Range;
use std::sync::Arc;
use crate::seam::{Failure, Kinds, Selection, Value};
use super::{Batch, Limit, Output, Packet, Rows, Token};
use std::task::Poll::{Pending,Ready};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Test;
impl Kinds for Test {
    type Selection = Mask;
    type Error = u8;
    type Bytes = Arc<[u8]>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Mask(u64);

thread_local! { static MEETS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl Selection for Mask {
    fn all(rows: Range<u64>) -> Self { Self(rows.fold(0, |bits, i| bits | (1 << i))) }
    fn count(&self) -> u64 { self.0.count_ones().into() }
    fn first(&self, n: u64) -> Self {
        let mut rest = self.0;
        for _ in 0..n.min(self.count()) { rest &= rest - 1; }
        Self(self.0 ^ rest)
    }
    fn clip(&self, rows: &Range<u64>) -> Self { self.and(&Self::all(rows.clone())) }
    fn meets(&self, rows: &Range<u64>) -> bool {
        MEETS.set(MEETS.get()+1);
        self.clip(rows).0 != 0
    }
    fn and(&self, other: &Self) -> Self { Self(self.0 & other.0) }
}

struct Job(Row, u64);
impl Token<Test> for Job {
    fn rows(&self) -> &Row { &self.0 }
}

fn open(rows: Range<u64>, ordered: bool, limit: Option<u64>) -> (Out,Option<Row>) {
    let limit = limit.map(|rows| Limit { rows, prefix: |v,_| v.clone() });
    Out::open(rows,ordered,limit,u64::MAX,Arc::default())
}

type Out = Output<Test, Job>;
type Row = Rows<Test, Job>;
type Work = Packet<Test, Job>;
#[cfg(not(all(loom,feature="loom")))]
#[path = "differential.rs"]
mod differential;
#[cfg(not(all(loom,feature="loom")))]
#[path = "drops.rs"]
mod drops;

fn parts(ordered: bool, limit: Option<u64>) -> (Out, [Row; 3]) {
    let (out, root) = open(0..12, ordered, limit);
    let mut p = out.packet();
    let (a, rest) = root.unwrap().split(4, &mut p).unwrap();
    let (b, c) = rest.split(8, &mut p).unwrap();
    p.flush();
    (out, [a,b,c])
}

#[cfg(not(all(loom,feature="loom")))]
fn made(r: Row) -> super::Finish<Test,Job> {
    let range = r.range();
    (r,Ok(Some(Batch { rows: Mask::all(range.clone()), value: Value::new(range.start) })))
}

fn emit(row: Row, p: &mut Work) {
    let r = row.range();
    row.finish(Ok(Some(Batch { rows: Mask::all(r.clone()), value: Value::new(r.start) })), p);
}

fn take(out: &Out) -> (u64, u64) {
    let Ready(Some(Ok(b))) = out.next() else { panic!("missing batch") };
    (*b.value.downcast_ref().unwrap(), b.rows.0)
}

#[cfg(not(all(loom, feature = "loom")))]
mod cases {
    use super::*;
    use crate::lock_count;

    #[test]
    fn errors_have_a_position_even_without_a_limit() {
        for limit in [None, Some(6), Some(7)] {
            let (o, [a,b,c]) = parts(true, limit);
            let mut p = o.packet();
            c.finish(Err(Failure::Format(9)), &mut p);
            emit(b, &mut p);
            p.flush();
            assert!(matches!(o.next(),Pending) && !o.ended());
            a.finish(Ok(Some(Batch { rows: Mask(0b1010), value: Value::new(0u64) })), &mut p);
            p.flush();
            assert!(o.ended());
            assert_eq!(o.open_regions(), 0);
            assert_eq!(o.head(), None);
            assert_eq!(o.ready(), 2);
            o.cancel(Failure::Format(7));
            assert_eq!(take(&o), (0,10));
            assert_eq!(take(&o), (4,240));
            if limit != Some(6) { assert!(matches!(o.next(),Ready(Some(Err(Failure::Format(9)))))); }
            assert!(matches!(o.next(),Ready(None)));
        }
    }

    #[test]
    fn unordered_bypasses_the_gap_and_stops_once() {
        for fail in [true,false] {
            let (o, [a,b,c]) = parts(false, Some(5));
            let mut p = o.packet();
            emit(c, &mut p);
            p.flush();
            assert_eq!(take(&o), (8,0xf00));
            if fail { b.finish(Err(Failure::Format(1)), &mut p); }
            else { b.finish(Ok(Some(Batch { rows: Mask(0xe0), value: Value::new(4u64) })), &mut p); }
            p.flush();
            assert!(o.ended() && !a.wanted());
            drop(a);
            if fail { assert!(matches!(o.next(),Ready(Some(Err(Failure::Format(1)))))); }
            else { assert_eq!(take(&o), (4,32)); }
            assert!(matches!(o.next(),Ready(None)));
        }
    }

    #[test]
    fn preserve_made_values_and_skip_withdrawn() {
        let (o, [a,b,c]) = parts(true, None);
        let mut p = o.packet();
        emit(c, &mut p);
        p.flush();
        o.tighten(Mask(0xb50));
        assert_eq!(o.head(), Some(4));
        assert!(!a.wanted() && b.wanted());
        drop(a);
        o.tighten(Mask(0x6ff));
        emit(b, &mut p);
        p.flush();
        assert_eq!(take(&o), (4,0xf0));
        assert_eq!(take(&o), (8,0xf00));
        assert!(o.ended() && matches!(o.next(),Ready(None)));
    }

    #[test]
    fn cancel_or_lose_exactly_once() {
        for cancel in [false,true] {
            let (o, [a,b,c]) = parts(true, None);
            if cancel { o.cancel(Failure::Format(2)); }
            drop(a);
            assert!(o.ended() && !b.wanted() && !c.wanted());
            o.cancel(Failure::Format(3));
            match o.next() {
                Ready(Some(Err(Failure::Format(2)))) => assert!(cancel),
                Ready(Some(Err(Failure::Lost(r)))) => assert!(!cancel && r == (0..4)),
                _ => panic!("wrong end"),
            }
            assert!(matches!(o.next(),Ready(None)));
        }
    }

    #[test]
    fn empty_and_invalid_closes_cannot_strand_the_head() {
        for (range,limit) in [(7..7,None), (1..5,Some(0))] {
            let (o,root) = open(range,true,limit);
            assert!(root.is_none() && o.ended() && matches!(o.next(),Ready(None)));
        }
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        a.finish(Ok(None),&mut p);
        b.finish(Ok(Some(Batch { rows: Mask(0), value: Value::new(1) })),&mut p);
        c.finish(Ok(Some(Batch { rows: Mask(1), value: Value::new(2) })),&mut p);
        drop(p);
        assert!(matches!(o.next(),Ready(Some(Ok(b))) if b.rows == Mask(0)));
        assert!(matches!(o.next(),Ready(Some(Err(Failure::Stuck(r,_)))) if r == (8..12)));
        let (o,r) = open(2..5,true,None);
        let r = r.unwrap().split(2, &mut o.packet()).unwrap_err();
        r.finish(Err(Failure::Stuck(2..5,"invalid cut")),&mut o.packet());
        assert!(matches!(o.next(),Ready(Some(Err(Failure::Stuck(..))))));
    }

    #[test]
    fn claim_by_row_and_return_unused_on_drop() {
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        for r in [c,b,a] { p.offer(Job(r,1)); }
        assert!(p.exchange(vec![],3));
        let Job(a,_) = p.pop().unwrap();
        assert_eq!(a.range(),0..4);
        drop(p);
        assert_eq!(o.waiting(),2);
        let mut q = o.packet();
        for at in [4,8] {
            assert!(q.exchange(vec![],1));
            let Job(r,_) = q.pop().unwrap();
            assert_eq!(r.range().start,at);
            emit(r,&mut q);
        }
        assert!(matches!(o.next(),Pending));
        emit(a,&mut q);
        assert_eq!((0..3).map(|_| take(&o).0).collect::<Vec<_>>(), [0,4,8]);
    }

    #[test]
    fn a_lost_tail_has_the_same_position_as_a_failed_tail() {
        let (o,[a,b,c]) = parts(true,None);
        drop(c);
        assert!(a.wanted() && b.wanted() && matches!(o.next(),Pending));
        let mut p = o.packet();
        emit(a,&mut p);
        emit(b,&mut p);
        p.flush();
        assert_eq!([take(&o),take(&o)],[(0,15),(4,240)]);
        assert!(matches!(o.next(),Ready(Some(Err(Failure::Lost(r)))) if r == (8..12)));
        assert!(o.ended());
    }

    #[test]
    fn returning_the_last_wanted_child_does_not_wait_for_a_cut() {
        let (o,root) = open(0..8,true,None);
        let mut p = o.packet();
        let (a,b) = root.unwrap().split(4,&mut p).unwrap();
        o.tighten(Mask(5));
        emit(a,&mut o.packet());
        assert!(o.ended() && !b.wanted());
        assert_eq!(take(&o),(0,15));
        drop((p,b));
        assert!(matches!(o.next(),Ready(None)));
    }

    #[test]
    fn a_child_can_return_before_the_explorer_flushes() {
        for first in [false,true] {
            let (o,root) = open(0..8,true,None);
            let mut p = o.packet();
            let (a,b) = root.unwrap().split(4,&mut p).unwrap();
            let (r,s) = if first { (a,b) } else { (b,a) };
            emit(r,&mut o.packet());
            p.flush();
            assert_eq!(o.head(),Some(s.range().start));
            emit(s,&mut p);
            p.flush();
            assert_eq!([take(&o),take(&o)],[(0,15),(4,240)]);
            assert!(o.ended());
        }
    }

    #[test]
    fn closing_after_advice_does_not_revisit_unrelated_regions() {
        let (o,root) = open(0..64,true,None);
        let mut p = o.packet();
        let mut r = root.unwrap();
        for i in 1..64 {
            let (a,b) = r.split(i,&mut p).unwrap();
            p.offer(Job(a,i-1));
            r = b;
        }
        p.flush();
        o.tighten(Mask(!1));
        MEETS.set(0);
        emit(r,&mut p);
        p.flush();
        assert!(MEETS.get() <= 2,"{} ranges",MEETS.get());
        assert_eq!(o.open_regions(),62);
        assert_eq!(o.head(),Some(1));
    }

    #[test]
    fn a_packet_behind_a_gap_changes_only_its_first_position() {
        let (o, [a,b,c]) = parts(true,None);
        let mut p = o.packet();
        p.exchange(vec![made(b),made(c)],0);
        assert!(o.shared.inspect(|l| l.positions().iter().filter(|p| p.is_empty()).count()) <= 1);
        o.tighten(Mask(0xf01));
        emit(a,&mut p);
        p.flush();
        assert_eq!([take(&o),take(&o)],[(0,15),(8,0xf00)]);
        assert!(o.ended() && matches!(o.next(),Ready(None)));
    }

    #[test]
    fn a_full_window_costs_no_claim_lock() {
        let (o,r) = Out::open(0..12,true,None,8,Arc::default());
        let mut p = o.packet();
        let (a,r) = r.unwrap().split(4,&mut p).unwrap();
        let (b,c) = r.split(8,&mut p).unwrap();
        p.offer(Job(c,8));
        p.flush();
        let before = lock_count();
        assert!(p.exchange(vec![],2));
        assert!(p.pop().is_none());
        assert_eq!(lock_count(),before);
        emit(a,&mut p);
        emit(b,&mut p);
        assert!(p.exchange(vec![],2));
        assert_eq!(p.pop().unwrap().1,8);
    }

    #[test]
    fn stalled_publisher_never_blocks_sampling_or_a_claim() {
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        p.offer(Job(b,4));
        p.flush();
        o.shared.inspect(|_| {
            assert!(!p.exchange(vec![],2));
            assert!(a.wanted() && c.wanted() && !o.ended());
            assert_eq!((o.head(),o.open_regions(),o.ready(),o.waiting()),(Some(0),3,0,1));
        });
        assert!(p.exchange(vec![],1));
        assert_eq!(p.pop().unwrap().1,4);
    }

    #[test]
    fn cuts_and_finishes_cost_one_section_for_a_packet() {
        let (o,root) = open(0..40,true,None);
        let mut p = o.packet();
        let mut r = root.unwrap();
        let before = lock_count();
        let mut results = vec![];
        for i in 1..40 {
            let (a,b) = r.split(i,&mut p).unwrap();
            results.push(made(a));
            r = b;
        }
        p.offer(Job(r,39));
        assert!(p.exchange(results,1));
        assert_eq!((o.head(),o.open_regions(),o.ready()),(Some(39),1,39));
        assert_eq!(lock_count()-before, u64::from(cfg!(feature="counts")));
        o.cancel(Failure::Format(2));
    }
}

#[cfg(all(loom,feature="loom"))]
#[path = "models.rs"]
mod models;

#[cfg(not(all(loom,feature="loom")))]
#[path = "review.rs"]
mod review;

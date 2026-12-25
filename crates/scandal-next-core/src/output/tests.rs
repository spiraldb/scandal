use std::ops::Range;
use std::sync::Arc;
use crate::seam::{Failure, Kinds, Selection, Value};
use super::{Output, Packet, Rows};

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

type Out = Output<Test, u64>;
type Row = Rows<Test, u64>;
type Work = Packet<Test, u64>;
#[cfg(not(all(loom,feature="loom")))]
#[path = "differential.rs"]
mod differential;
#[cfg(not(all(loom,feature="loom")))]
#[path = "drops.rs"]
mod drops;

fn parts(ordered: bool, limit: Option<u64>) -> (Out, [Row; 3]) {
    let (out, root) = Out::open(0..12, ordered, limit);
    let mut p = out.packet();
    let (a, rest) = root.unwrap().split(4, &mut p).unwrap();
    let (b, c) = rest.split(8, &mut p).unwrap();
    p.flush();
    (out, [a,b,c])
}

fn emit(row: Row, p: &mut Work) {
    let r = row.range();
    row.finish(Mask::all(r.clone()), Some(Value::new(r.start)), p);
}

fn take(out: &Out) -> (u64, u64) {
    let b = out.next().unwrap().unwrap();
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
            c.fail(Failure::Format(9), &mut p);
            emit(b, &mut p);
            p.flush();
            assert!(o.next().is_none() && !o.ended());
            a.finish(Mask(0b1010), Some(Value::new(0u64)), &mut p);
            p.flush();
            assert!(o.ended());
            assert_eq!(o.open_regions(), 0);
            assert_eq!(o.head(), None);
            assert_eq!(o.ready(), 2);
            o.cancel(Failure::Format(7));
            assert_eq!(take(&o), (0,10));
            assert_eq!(take(&o), (4,240));
            if limit != Some(6) { assert!(matches!(o.next(), Some(Err(Failure::Format(9))))); }
            assert!(o.next().is_none());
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
            if fail { b.fail(Failure::Format(1), &mut p); }
            else { b.finish(Mask(0xe0), Some(Value::new(4u64)), &mut p); }
            p.flush();
            assert!(o.ended() && !a.wanted());
            drop(a);
            if fail { assert!(matches!(o.next(), Some(Err(Failure::Format(1))))); }
            else { assert_eq!(take(&o), (4,32)); }
            assert!(o.next().is_none());
        }
    }

    #[test]
    fn intersect_open_and_buffered_and_skip_withdrawn() {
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
        assert_eq!(take(&o), (4,0x50));
        assert_eq!(take(&o), (8,0x200));
        assert!(o.ended() && o.next().is_none());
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
                Some(Err(Failure::Format(2))) => assert!(cancel),
                Some(Err(Failure::Lost(r))) => assert!(!cancel && r == (0..4)),
                _ => panic!("wrong end"),
            }
            assert!(o.next().is_none());
        }
    }

    #[test]
    fn empty_and_invalid_closes_cannot_strand_the_head() {
        for (range,limit) in [(7..7,None), (1..5,Some(0))] {
            let (o,root) = Out::open(range,true,limit);
            assert!(root.is_none() && o.ended() && o.next().is_none());
        }
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        a.finish(Mask(1),None,&mut p);
        b.finish(Mask(0),Some(Value::new(1)),&mut p);
        c.finish(Mask(1),Some(Value::new(2)),&mut p);
        drop(p);
        assert!(matches!(o.next(),Some(Err(Failure::Stuck(r,_))) if r == (8..12)));
        let (o,r) = Out::open(2..5,true,None);
        assert!(r.unwrap().split(2, &mut o.packet()).is_none());
        assert!(matches!(o.next(),Some(Err(Failure::Stuck(..)))));
    }

    #[test]
    fn claim_by_row_keep_children_and_obey_window() {
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        p.offer(c,8);
        p.offer(a,0);
        p.offer(b,4);
        assert!(p.exchange(3,4));
        let (first,_) = p.pop().unwrap();
        assert!(p.pop().is_none());
        let (x,y) = first.split(2,&mut p).unwrap();
        p.offer(x,0);
        p.offer(y,2);
        let (x,_) = p.pop().unwrap();
        let (y,_) = p.pop().unwrap();
        assert_eq!((x.range(),y.range()), (0..2,2..4));
        p.flush();
        let mut q = o.packet();
        assert!(q.exchange(2,8));
        let (b,at) = q.pop().unwrap();
        assert_eq!(at,4);
        assert!(q.pop().is_none());
        emit(b,&mut q);
        q.flush();
        assert!(o.next().is_none());
        emit(x,&mut p);
        emit(y,&mut p);
        assert!(p.exchange(1,0));
        let (c,at) = p.pop().unwrap();
        assert_eq!(at,8);
        emit(c,&mut p);
        p.flush();
        assert_eq!((0..4).map(|_| take(&o).0).collect::<Vec<_>>(), [0,2,4,8]);
    }

    #[test]
    fn a_lost_tail_has_the_same_position_as_a_failed_tail() {
        let (o,[a,b,c]) = parts(true,None);
        drop(c);
        assert!(a.wanted() && b.wanted() && o.next().is_none());
        let mut p = o.packet();
        emit(a,&mut p);
        emit(b,&mut p);
        p.flush();
        assert_eq!([take(&o),take(&o)],[(0,15),(4,240)]);
        assert!(matches!(o.next(),Some(Err(Failure::Lost(r))) if r == (8..12)));
        assert!(o.ended());
    }

    #[test]
    fn returning_the_last_wanted_child_does_not_wait_for_a_cut() {
        let (o,root) = Out::open(0..8,true,None);
        let mut p = o.packet();
        let (a,b) = root.unwrap().split(4,&mut p).unwrap();
        o.tighten(Mask(5));
        emit(a,&mut o.packet());
        assert!(o.ended() && !b.wanted());
        assert_eq!(take(&o),(0,5));
        drop((p,b));
        assert!(o.next().is_none());
    }

    #[test]
    fn a_child_can_return_before_the_explorer_flushes() {
        for first in [false,true] {
            let (o,root) = Out::open(0..8,true,None);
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
        let (o,root) = Out::open(0..64,true,None);
        let mut p = o.packet();
        let mut r = root.unwrap();
        for i in 1..64 {
            let (a,b) = r.split(i,&mut p).unwrap();
            p.offer(a,i-1);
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
        emit(b,&mut p);
        emit(c,&mut p);
        p.flush();
        assert!(o.shared.state.lock().unwrap().live.rewritten_ranges() <= 1);
        o.tighten(Mask(0xf01));
        emit(a,&mut p);
        p.flush();
        assert_eq!([take(&o),take(&o)],[(0,1),(8,0xf00)]);
        assert!(o.ended() && o.next().is_none());
    }

    #[test]
    fn a_full_window_costs_no_claim_lock() {
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        p.offer(c,8);
        p.flush();
        let before = lock_count();
        assert!(p.exchange(2,8));
        assert!(p.pop().is_none());
        assert_eq!(lock_count(),before);
        emit(a,&mut p);
        emit(b,&mut p);
        assert!(p.exchange(2,8));
        assert_eq!(p.pop().unwrap().1,8);
    }

    #[test]
    fn stalled_publisher_never_blocks_sampling_or_a_claim() {
        let (o,[a,b,c]) = parts(true,None);
        let mut p = o.packet();
        p.offer(b,4);
        p.flush();
        let guard = o.shared.state.try_lock().unwrap();
        assert!(!p.exchange(2,12));
        assert!(a.wanted() && c.wanted() && !o.ended());
        assert_eq!((o.head(),o.open_regions(),o.ready(),o.waiting()),(Some(0),3,0,1));
        drop(guard);
        assert!(p.exchange(1,12));
        assert_eq!(p.pop().unwrap().1,4);
    }

    #[test]
    fn cuts_and_finishes_cost_one_section_for_a_packet() {
        let (o,root) = Out::open(0..40,true,None);
        let mut p = o.packet();
        let mut r = root.unwrap();
        let before = lock_count();
        for i in 1..40 {
            let (a,b) = r.split(i,&mut p).unwrap();
            emit(a,&mut p);
            r = b;
        }
        p.offer(r,39);
        assert!(p.exchange(1,40));
        assert_eq!((o.head(),o.open_regions(),o.ready()),(Some(39),1,39));
        assert_eq!(lock_count()-before, u64::from(cfg!(feature="counts")));
        o.cancel(Failure::Format(2));
    }
}

#[cfg(all(loom,feature="loom"))]
mod models {
    use super::*;
    use loom::thread;

    #[test]
    fn loom_delivery_has_no_gap_or_duplicate() {
        loom::model(|| {
            let (o,[a,b,c]) = parts(true,None);
            let mut p = o.packet();
            let mut q = o.packet();
            let t = thread::spawn(move || { emit(b,&mut q); emit(c,&mut q); q.flush(); });
            emit(a,&mut p);
            p.flush();
            let first = take(&o);
            t.join().unwrap();
            assert_eq!([first,take(&o),take(&o)],[(0,15),(4,240),(8,0xf00)]);
            assert!(o.ended() && o.next().is_none());
        });
    }

    #[test]
    fn loom_end_against_last_close() {
        loom::model(|| {
            let (o,r) = Out::open(0..4,true,None);
            let mut p = o.packet();
            let t = thread::spawn(move || { emit(r.unwrap(),&mut p); p.flush(); });
            o.cancel(Failure::Format(3));
            t.join().unwrap();
            assert!(o.ended());
            assert!(matches!(o.next(),Some(Ok(_)|Err(Failure::Format(3)))));
            assert!(o.next().is_none());
        });
    }

    #[test]
    fn loom_finish_against_tighten() {
        loom::model(|| {
            let (o,[a,b,c]) = parts(true,None);
            let mut p = o.packet();
            let t = thread::spawn(move || { emit(b,&mut p); p.flush(); });
            o.tighten(Mask(0x51));
            t.join().unwrap();
            assert!(!c.wanted());
            drop(c);
            emit(a,&mut o.packet());
            assert_eq!([take(&o),take(&o)],[(0,1),(4,0x50)]);
            assert!(o.ended() && o.next().is_none());
        });
    }
}

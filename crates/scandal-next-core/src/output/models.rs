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
        assert!(o.ended() && matches!(o.next(),Ready(None)));
    });
}

#[test]
fn loom_end_against_last_close() {
    loom::model(|| {
        let (o,r) = open(0..4,true,None);
        let mut p = o.packet();
        let t = thread::spawn(move || { emit(r.unwrap(),&mut p); p.flush(); });
        o.cancel(Failure::Format(3));
        t.join().unwrap();
        assert!(o.ended());
        assert!(matches!(o.next(),Ready(Some(Ok(_)|Err(Failure::Format(3))))));
        assert!(matches!(o.next(),Ready(None)));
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
        assert_eq!([take(&o),take(&o)],[(0,15),(4,0xf0)]);
        assert!(o.ended() && matches!(o.next(),Ready(None)));
    });
}

#[test]
fn loom_claim_against_publication() {
    loom::model(|| {
        let (o,r) = open(0..4,true,None);
        let mut p = o.packet();
        p.offer(Job(r.unwrap(),3));
        let t = thread::spawn(move || drop(p));
        let mut q = o.packet();
        q.exchange(vec![],1);
        let first = q.pop();
        t.join().unwrap();
        assert!(q.exchange(vec![],1));
        let mut claimed = first.into_iter().chain(q.pop());
        let Job(r,3) = claimed.next().unwrap() else { panic!() };
        assert!(claimed.next().is_none());
        emit(r,&mut q);
        assert_eq!(take(&o),(0,15));
    });
}

#[test]
fn loom_end_against_next() {
    loom::model(|| {
        let (o,r) = open(0..4,true,None);
        let mut p = o.packet();
        let t = thread::spawn(move || emit(r.unwrap(),&mut p));
        let answer = o.next();
        t.join().unwrap();
        let item = match answer { Pending => o.next(), ready => ready };
        assert!(matches!(item,Ready(Some(Ok(b))) if b.rows == Mask(15)));
        assert!(matches!(o.next(),Ready(None)));
    });
}

#[derive(Clone,Copy)]
enum Change { Offer, Head, Advice, Batch, Lost, Cancel, End }

fn park(change: Change, host: bool) {
    loom::model(move || {
        let (o,[a,b,_c]) = parts(!matches!(change,Change::Batch),None);
        let mut keep = [Some(a),Some(b)];
        let row = match change {
            Change::Offer | Change::Batch => keep[1].take(),
            Change::Lost | Change::Head => keep[0].take(),
            _ => None,
        };
        let events = o.shared.events.clone();
        let mut p = o.packet();
        let other = Output { shared: o.shared.clone() };
        let t = thread::spawn(move || {
            let events = &o.shared.events;
            let key = if host { events.register_host() } else { events.register(0) };
            let changed = || match change {
                Change::Offer => o.waiting() > 0,
                Change::Head | Change::Advice => o.head() != Some(0),
                Change::Batch => o.ready() > 0,
                _ => o.ended(),
            };
            if !changed() {
                while key.waiting() { thread::park(); }
                assert!(changed());
            }
        });
        match change {
            Change::Offer => { p.offer(Job(row.unwrap(),4)); drop(p); }
            Change::Head => row.unwrap().finish(Ok(None),&mut p),
            Change::Advice => other.tighten(Mask(0xff0)),
            Change::Batch => emit(row.unwrap(),&mut p),
            Change::Lost => drop(row),
            Change::Cancel => other.cancel(Failure::Format(4)),
            Change::End => other.tighten(Mask(0)),
        }
        let wake = if host { events.take_host_wake() } else { events.take_wakes() == 1 };
        if wake { t.thread().unpark(); }
        t.join().unwrap();
    });
}

#[test]
fn loom_park_on_work() { park(Change::Offer,false); }
#[test]
fn loom_park_on_head() { park(Change::Head,false); park(Change::Advice,false); }
#[test]
fn loom_park_on_delivery() { park(Change::Batch,true); }
#[test]
fn loom_park_on_end() {
    for host in [true,false] {
        for change in [Change::Lost,Change::Cancel,Change::End] { park(change,host); }
    }
}

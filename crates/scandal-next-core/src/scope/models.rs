use super::*;
use loom::thread;

#[test]
fn loom_land_against_park() {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    loom::model(move || {
        count.fetch_add(1,Relaxed);
        let f = Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
            0 => {
                let mut a = spec(0);
                a.spans.push(span(1));
                layout(0,10..50,vec![a,spec(1)])
            }
            1 => slots(&[0,1]),
            _ if m.iter().any(|v| v.slot == 0) => close(0),
            _ => Ask::Wait,
        });
        let mut h = Host::default();
        Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut h);
        let w = h.reads.pop().unwrap().2;
        let worker = thread::spawn(move || {
            let mut k = Host::default();
            w.land(Ok(Arc::from([1])),&mut k);
            k
        });
        h.run(&f);
        let mut k = worker.join().unwrap();
        k.run(&f);
        assert_eq!(k.out.len()+h.out.len(),1);
    });
    assert!(runs.load(Relaxed)>1);
}

#[test]
fn loom_shared_ask_against_publish() {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    loom::model(move || {
        count.fetch_add(1,Relaxed);
        let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
            0 => base(),
            1 => Ask::Cut(30),
            2 => slots(&[0]),
            _ => {
                assert_eq!(m.len(),1);
                assert!(m[0].value.is_ok());
                Ask::Close(Rows(r.rows.clone()),Some((0,0)))
            }
        });
        let mut a = Host::default();
        Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut a);
        let mut b = Host::default();
        b.explore(a.work.pop_front().unwrap());
        let worker = thread::spawn(move || {
            b.run(&f);
            b
        });
        let g = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
            2 => slots(&[0]),
            _ => {
                assert_eq!(m.len(),1);
                Ask::Close(Rows(r.rows.clone()),Some((0,0)))
            }
        });
        a.run(&g);
        let b = worker.join().unwrap();
        assert_eq!(a.out.len()+b.out.len(),2);
        assert_eq!(a.wakes+b.wakes,3);
    });
    assert!(runs.load(Relaxed)>1);
}

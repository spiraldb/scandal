use super::*;

#[test]
fn forty_regions_one_job_one_price_and_one_release() {
    let calls = Arc::new(AtomicUsize::new(0));
    let paid = AtomicUsize::new(0);
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| {
        if n == 0 {
            let mut a = spec(0);
            let calls = calls.clone();
            a.spans.push(span(1));
            a.recipe = Arc::new(move |_| {
                calls.fetch_add(1,Relaxed);
                Ok(Step::Ready(Value::new(23u32),1))
            });
            return layout(0,10..50,vec![a]);
        }
        if r.rows.end - r.rows.start > 1 { return Ask::Cut(r.rows.start+1); }
        if m.is_empty() { return slots(&[0]); }
        assert_eq!(m.len(),1);
        paid.fetch_add(m[0].ns as usize,Relaxed);
        Ask::Close(Rows(r.rows.clone()),Some((0,0)))
    });
    let mut h = Host::start(&f);
    assert_eq!(h.reads.len(),1);
    h.land(0,1);
    h.run(&f);
    assert_eq!(h.out.len(),40);
    assert_eq!(calls.load(Relaxed),1);
    assert_eq!(paid.load(Relaxed),1);
    assert_eq!(Arc::strong_count(&calls),1);
    for (r,b) in h.out {
        let b = b.unwrap().unwrap();
        assert_eq!(b.rows.0,r);
        assert_eq!(b.value.downcast_ref::<u32>(),Some(&23));
    }
}

#[test]
fn drop_only_disjoint_scopes_and_allow_reuse() {
    let held = Arc::new(());
    let mut h = Host::default();
    let f = Script(|r: &Region,n,_: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            let pin = held.clone();
            a.recipe = Arc::new(move |_| Ok(Step::Ready(Value::new(pin.clone()),1)));
            layout(0,10..20,vec![a])
        }
        1 => Ask::Cut(20),
        2 if r.rows.start == 20 => layout(0,20..50,vec![spec(1)]),
        2 => slots(&[0]),
        _ => Ask::Close(Rows(r.rows.clone()),None),
    });
    Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut h);
    let right = h.work.pop_back().unwrap();
    h.run(&f);
    assert_eq!(Arc::strong_count(&held),1);
    right.drive(&f,&mut h);
    assert!(matches!(&h.out[..],[(_,Ok(None)),(_,Ok(None))]));
}

#[test]
fn cross_scope_dependencies_and_hits_before_and_after_publication() {
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => layout(0,10..50,vec![spec(0)]),
        1 => {
            let mut a = spec(1);
            a.inputs = vec![edge(0,0,true)];
            a.recipe = Arc::new(|x| {
                assert_eq!(x.values[0].unwrap().downcast_ref::<u32>(),Some(&0));
                Ok(Step::Ready(Value::new(1u32),0))
            });
            layout(1,10..50,vec![a])
        }
        2 => slots(&[0]),
        3 => Ask::Cut(30),
        4 => {
            let mut b = spec(2);
            b.rows = r.rows.clone();
            b.inputs = vec![edge(1,0,true)];
            layout(2,r.rows.clone(),vec![b])
        }
        5 => Ask::Slots(vec![(0,0,Rows(1..3)),(1,0,Rows(1..3)),(2,0,Rows(1..3))]),
        _ => {
            assert!(!m.is_empty());
            if m.iter().any(|v| v.scope == 2) { Ask::Close(Rows(r.rows.clone()),Some((2,0))) }
            else { Ask::Wait }
        }
    });
    let mut h = Host::default();
    Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut h);
    h.work.pop_front().unwrap().drive(&f,&mut h);
    let last = h.work.pop_back().unwrap();
    h.run(&f);
    last.drive(&f,&mut h);
    h.run(&f);
    assert!(matches!(&h.out[..],[(_,Ok(Some(_))),(_,Ok(Some(_)))]));
}

#[test]
fn pending_cut_tells_both_children_once() {
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.spans.push(span(1));
            layout(0,10..50,vec![a,spec(1)])
        }
        1 => slots(&[0,1]),
        2 => Ask::Cut(11),
        3 => { assert!(m.is_empty()); Ask::Wait }
        4 => {
            assert_eq!(m.len(),1);
            assert_eq!(m[0].slot,0);
            Ask::Close(Rows(r.rows.clone()),Some((0,0)))
        }
        _ => unreachable!()
    });
    let mut h = Host::start(&f);
    assert!(h.out.is_empty());
    assert_eq!(h.reads.len(),1);
    h.land(0,1);
    h.run(&f);
    assert!(matches!(&h.out[..],[(_,Ok(Some(_))),(_,Ok(Some(_)))]));
}

#[test]
fn sibling_cannot_change_selection() {
    let h = Host::start(&Script(|r: &Region,n,_: &[Made<'_,K>]| match n {
        0 => base(),
        1 => Ask::Cut(30),
        2 => Ask::Slots(vec![(0,0,Rows(r.rows.clone()))]),
        _ => Ask::Close(Rows(r.rows.clone()),None),
    }));
    assert_eq!(h.out.len(),2);
    assert_eq!(h.out.iter().filter(|(_,b)| matches!(b,Err(Failure::Stuck(..)))).count(),1);
}

#[test]
fn close_from_parent_result_without_reasking() {
    let h = Host::start(&Script(|r: &Region,n,_: &[Made<'_,K>]| match n {
        0 => base(),
        1 => slots(&[0]),
        2 => Ask::Cut(30),
        3 => Ask::Close(Rows(r.rows.clone()),Some((0,0))),
        _ => panic!(),
    }));
    assert!(matches!(&h.out[..],[(_,Ok(Some(_))),(_,Ok(Some(_)))]));
}

#[test]
fn copying_made_slots_preserves_input_checks() {
    let h = Host::start(&Script(|_: &Region,n,_: &[Made<'_,K>]| match n {
        0 => base(),
        1 => layout(1,10..50,vec![spec(3)]),
        2 => slots(&[0,1]),
        3 => Ask::Cut(30),
        4 => slots(&[1]),
        _ => panic!("accepted an unasked dependency"),
    }));
    assert!(matches!(&h.out[..],[(_,Err(Failure::Stuck(..))),(_,Err(Failure::Stuck(..)))]));
}

#[test]
fn reusing_a_scope_number_cannot_rebind_an_old_input() {
    let h = Host::start(&Script(|r: &Region,n,_: &[Made<'_,K>]| match n {
        0 => layout(0,10..30,vec![spec(0)]),
        1 => {
            let mut b = spec(1);
            b.inputs.push(edge(0,0,true));
            layout(1,10..50,vec![b])
        }
        2 => Ask::Cut(30),
        3 if r.rows.start == 10 => Ask::Close(Rows(r.rows.clone()),None),
        3 => layout(0,30..50,vec![spec(2)]),
        4 => Ask::Slots(vec![(0,0,Rows(1..3)),(1,0,Rows(1..3))]),
        _ => panic!("old input was rebound"),
    }));
    assert_eq!(h.out.len(),2);
    assert!(matches!(h.out[1].1,Err(Failure::Stuck(..))));
}

#[test]
fn inherited_hits_have_original_publication_order() {
    let h = Host::start(&Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => layout(0,10..50,vec![spec(0),spec(1),spec(2)]),
        1 => slots(&[2,0]),
        2 => slots(&[1]),
        3 => Ask::Cut(30),
        4 => slots(&[0,1,2]),
        _ => {
            assert_eq!(m.iter().map(|x| (x.slot,x.ns)).collect::<Vec<_>>(),[(2,0),(0,0),(1,0)]);
            Ask::Close(Rows(r.rows.clone()),None)
        }
    }));
    assert_eq!(h.out.len(),2);
}

#[test]
fn slot_with_more_shared_across_cut_and_required_failure() {
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.recipe = Arc::new(|x| match x.bytes.len() {
                0 => Ok(Step::More(vec![span(1)])),
                _ => Err(9),
            });
            let mut b = spec(1);
            b.inputs.push(edge(0,0,true));
            b.recipe = Arc::new(|_| panic!());
            layout(0,10..50,vec![a,b])
        }
        1 => Ask::Cut(30),
        2 => slots(&[0,1]),
        _ if m.iter().any(|v| v.slot == 1) => Ask::Close(Rows(r.rows.clone()),Some((0,1))),
        _ => Ask::Wait,
    });
    let mut h = Host::start(&f);
    assert_eq!(h.reads.len(),1);
    h.land(0,1);
    h.run(&f);
    assert!(matches!(&h.out[..],[(_,Err(Failure::Format(9))),(_,Err(Failure::Format(9)))]));
}

#[cfg(feature="counts")]
#[test]
fn made_dictionary_hit_needs_no_lock() {
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut dictionary = spec(0);
            dictionary.spans.push(span(1));
            layout(0,10..50,vec![dictionary])
        }
        1 => Ask::Cut(30),
        2 => slots(&[0]),
        _ => {
            assert_eq!(m.len(),1);
            Ask::Close(Rows(r.rows.clone()),Some((0,0)))
        }
    });
    let mut h = Host::default();
    Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut h);
    let late = h.work.pop_back().unwrap();
    // The late sibling never subscribes while the first makes the value.
    let observe = || {
        let before = (crate::lock_count(), crate::traffic());
        let view = local::View { held: &late.run.held, local: &late.run.local };
        let status = view.standing(0, 0);
        assert_eq!((crate::lock_count(), crate::traffic()), before);
        status
    };
    assert_eq!(observe(), Some(Standing::Unasked));
    h.run(&f);
    assert_eq!(observe(), Some(Standing::Asked));
    h.land(0,1);
    h.run(&f);
    assert_eq!(observe(), Some(Standing::Made));
    let before = crate::lock_count();
    late.drive(&f,&mut h);
    h.run(&f);
    assert_eq!(h.out.len(),2);
    assert_eq!(crate::lock_count(),before);
}

#[test]
fn late_hit_borrows_answer_and_keeps_key_across_rehash() {
    let recipe: Recipe = Arc::new(|_| Ok(Step::Ready(Value::new(17u32),0)));
    let f = Script(|r: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.recipe = recipe.clone();
            layout(0,10..50,vec![a])
        }
        1 => Ask::Cut(30),
        2 => slots(&[0]),
        3 if r.rows.start == 10 => close(0),
        3 => {
            assert_eq!(m.len(),1);
            assert_eq!(m[0].value.unwrap().downcast_ref::<u32>(),Some(&17));
            // Only the fixture and the original scope hold the recipe.
            assert_eq!(Arc::strong_count(&recipe),2);
            layout(1,30..50,vec![spec(1),spec(2),spec(0)])
        }
        4 => Ask::Slots(vec![(1,0,Rows(1..3)),(1,2,Rows(1..3))]),
        _ => panic!("duplicate key escaped the rebuilt index"),
    });
    let mut host = Host::default();
    Ticket::new(Region { rows: 10..50 },0,10..50).drive(&f,&mut host);
    let late = host.work.pop_back().unwrap();
    host.run(&f);
    late.drive(&f,&mut host);
    let region = &host.work.front().unwrap().run;
    let held = region.held[0].shared.as_ref().unwrap();
    assert_eq!(Arc::strong_count(held),1);
    let original = held.slots[0].result(&region.held).unwrap();
    let hit = region.local.slots[0].result(&region.held).unwrap();
    assert!(std::ptr::eq(original,hit));
    host.run(&f);
    assert!(matches!(host.out[1].1,Err(Failure::Stuck(_,"duplicate key"))));
}

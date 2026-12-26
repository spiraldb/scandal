use super::*;
use crate::toy::{FILE, Toy};

// Seed 1089. The old user closes during a peer's More, just before
// the bytes arrive. That peer must see the same success on binding.
#[test]
fn landing_during_bind_survives_last_close() {
    let mut io = Io::<Toy>::default();
    let mut retired = vec![];
    let key = (FILE.source(),4);
    let span = Span::new(key.0,4..5);
    let backing = Arc::new(Backing { span: span.clone(), bytes: Ok(Arc::from([1])), _charge: None });
    let answer = Answer::<Toy>::default();
    let id = io.spans.entries.insert(Extent { ahead:false, end: 5, users: SmallVec::new(), holds: smallvec::smallvec![answer.clone()], binding: 0, status: Status::Flying((2,2),5) });
    io.spans.by_source.source(key.0).insert(0,(key.1,id,5,true));
    io.flying.insert((2,2),1);
    io.owners = 1;
    io.release(&[(span.clone(),answer)],&mut retired);
    io.settle(Arc::into_inner(backing).unwrap(),&mut SmallVec::new(),&mut retired);
    let edge = Edge::Device(span,Default::default(),id);
    assert!(io.resolve(&edge));
    io.finish(0,&mut retired);
    assert!(io.spans.cover().is_empty());
}

#[test]
fn intermediate_lease_return_leaves_the_whole_pin_set_untouched() {
    let source = FILE.source();
    let mut io = Io::<Toy>::default();
    let mut retired = vec![];
    let span = Span::new(source,0..4);
    let bytes = Arc::new(Backing { span: span.clone(), bytes: Ok(Arc::from([0;4])), _charge: None });
    let answer = Answer::<Toy>::default();
    let id = io.spans.entries.insert(Extent { ahead:false, end: 4, users: SmallVec::new(), holds: smallvec::smallvec![answer.clone()], binding: 0, status: Status::Known(Landed::Shared(bytes)) });
    io.spans.by_source.source(source).insert(0,(0,id,4,true));
    io.owners = 0b11;
    io.release(&[(span,answer)],&mut retired);
    let before = io.spans[&(source,0)].binding;
    io.finish(0,&mut retired);
    assert_eq!(io.spans[&(source,0)].binding,before, "only the last borrower should edit the extent");

    // A new lease asks for a subrange before the last borrower returns.
    io.owners |= 1;
    let mut pins = vec![];
    io.pin(&mut Edge::Device(Span::new(source,1..3),Default::default(),usize::MAX),&FxHashMap::default(),&mut pins);
    io.release(&pins,&mut retired);
    io.owners |= 0b100;
    let mut pins = vec![];
    io.pin(&mut Edge::Device(Span::new(source,1..3),Default::default(),usize::MAX),&FxHashMap::default(),&mut pins);
    io.release(&pins,&mut retired);
    io.finish(2,&mut retired);
    assert_eq!(io.binding.len(),2, "equal borrower sets should share a mask");
    io.finish(1,&mut retired);
    assert_eq!(io.spans.cover(),[Span::new(source,1..3)]);
    io.finish(0,&mut retired);
    assert!(io.spans.cover().is_empty());
    assert_eq!(retired.len(),3);
}

#[test]
fn closing_a_prefix_does_not_move_every_later_offset_per_column() {
    let source = FILE.source();
    let mut io = Io::<Toy>::default();
    let mut pins = vec![];
    let files = FxHashMap::from_iter([(source,FILE.into())]);
    for at in 0..1024 {
        let mut edge = Edge::Device(Span::new(source,at..at+1),Default::default(),usize::MAX);
        io.pin(&mut edge,&files,&mut pins);
    }
    let before = std::ptr::from_ref(&io.spans.by_source.source(source)[1023]);
    // A peer closes the second region while the first is leased.
    io.release(&pins.drain(105..210).collect::<Vec<_>>(),&mut vec![]);
    assert_eq!(before,std::ptr::from_ref(&io.spans.by_source.source(source)[1023-105]));
    io.release(&pins.drain(..105).collect::<Vec<_>>(),&mut vec![]);
    let after = std::ptr::from_ref(&io.spans.by_source.source(source)[1023-210]);
    assert_eq!(before,after);
    assert_eq!(io.spans.entries.len(),814);
}

#[test]
fn pricing_one_group_never_copies_unrelated_flights() {
    let mut io = Io::<Toy>::default();
    for i in 0..100u32 {
        let source = Source::new(&i.to_le_bytes(),b"v1");
        for a in [0,40,80] {
            let id = io.spans.entries.insert(Extent { ahead:false, end:a+20, users:SmallVec::new(), holds:smallvec::smallvec![Default::default()],
                binding:0, status:Status::Flying((0,0),a+20) });
            let ranges = io.spans.by_source.source(source);
            ranges.insert(ranges.len(),(a,id,a+20,true));
        }
    }
    let source = Source::new(&90u32.to_le_bytes(),b"v1");
    // Optional pins have no user until a real demand arrives and
    // cannot count as paid while still missing.
    io.hold(&Span::new(source,60..70),&FxHashMap::from_iter([(source,FILE.into())]),&mut vec![],None);
    let ask = Span::new(source,50..80);
    let mut snapshot = Vec::new();
    io.spans.publish().overlaps(&ask,&mut snapshot);
    assert_eq!(snapshot.len(),1,"only the crossing extent can change this quote");
    assert_eq!(snapshot[0],Span::new(ask.source,40..60));
}

#[test]
fn a_failed_interior_leaves_the_directory_before_its_waiters_run() {
    let source = FILE.source();
    let names = FxHashMap::from_iter([(source,FILE.into())]);
    let mut io = Io::<Toy>::default();
    let mut retired = vec![];
    let mut old = vec![];
    let mut page = Edge::Device(Span::new(source,0..4),Default::default(),usize::MAX);
    let span = Span::new(source,1..3);
    let mut part = Edge::Device(span.clone(),Default::default(),usize::MAX);
    for edge in [&mut page,&mut part] { io.pin(edge,&names,&mut old); }
    io.spans.get_mut(&(source,1)).status = Status::Flying((0,0),3);
    io.flying.insert((0,0),1);
    io.settle(Backing { span:span.clone(),bytes:Err(Failure::Dropped(span.clone())),_charge:None },
              &mut SmallVec::new(),&mut retired);
    assert!(!io.spans.occupied(source,1,3));
    let mut retry = Edge::Device(span,Default::default(),usize::MAX);
    let mut pins = vec![];
    io.pin(&mut retry,&names,&mut pins);
    assert!(!retry.ready());
    for edge in [page,part] { assert!(matches!(edge.bytes(),Err(Failure::Dropped(_)))); }
    io.release(&old,&mut retired);
    assert_eq!(io.spans.cover(),[Span::new(source,1..3)]);
    io.release(&pins,&mut retired);
    assert!(io.spans.cover().is_empty());
}

#[test]
fn a_price_snapshot_keeps_only_the_intersecting_pieces_of_a_long_run() {
    let source = FILE.source();
    let mut io = Io::<Toy>::default();
    let mut pins = vec![];
    let files = FxHashMap::from_iter([(source,FILE.into())]);
    for at in 0..256 {
        let mut edge = Edge::Device(Span::new(source,at..at+1),Default::default(),usize::MAX);
        io.pin(&mut edge,&files,&mut pins);
    }
    let snapshot = io.spans.publish();
    io.release(&pins.drain(10..200).collect::<Vec<_>>(),&mut vec![]);
    let ask = Span::new(source,150..151);
    let mut matches = vec![];
    io.spans.publish().overlaps(&ask,&mut matches);
    assert!(matches.is_empty());
    snapshot.overlaps(&ask,&mut matches);
    assert_eq!(matches,[ask]);
}

// Keep old quotes through splits, arbitrary releases and reuse of the
// same slab indices for a different revision. Compare with byte counts
// maintained independently of the extent boundaries.
#[test]
fn paid_generations_survive_split_release_and_revision_reuse() {
    let files = [FILE,crate::seam::Name { object:FILE.object, revision:b"v2" }];
    let names = FxHashMap::from_iter(files.map(|f| (f.source(),f.into())));
    let mut io = Io::<Toy>::default();
    let mut history = vec![];
    let mut counts = [[0u32;64];2];
    let mut live = Vec::<(usize,Pins<Toy>)>::new();
    let mut seed = 872392007u64;
    let mut pick = |n| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 32) as usize % n
    };
    for step in 0..2048 {
        if step % 13 == 0 { history.push((io.spans.publish(),counts)); }
        if !live.is_empty() && (step % 64 >= 48 || pick(2) == 0) {
            let (v,pins) = live.swap_remove(pick(live.len()));
            for i in pins[0].0.bytes.clone() { counts[v][i as usize] -= 1; }
            io.release(&pins,&mut vec![]);
        } else {
            let v = pick(2);
            let start = pick(64);
            let end = start + 1 + pick(64-start);
            let span = Span::new(files[v].source(),start as u64..end as u64);
            let mut edge = Edge::Device(span.clone(),Default::default(),usize::MAX);
            let mut pins = vec![];
            io.pin(&mut edge,&names,&mut pins);
            io.pin(&mut edge,&names,&mut pins);
            assert_eq!(pins.len(),1);
            assert_eq!(pins[0].0,span);
            live.push((v,pins));
            for count in &mut counts[v][start..end] { *count += 1; }
        }
        // Check the live pins before any outstanding lease releases them.
        for (v,file) in files.iter().enumerate() {
            let mut actual = [0u32;64];
            for piece in io.spans.cover().into_iter().filter(|p| p.source == file.source()) {
                let e = &io.spans[&(piece.source,piece.bytes.start)];
                for i in piece.bytes { actual[i as usize] += e.holds.len() as u32; }
            }
            assert_eq!(actual,counts[v],"step {step}");
        }
    }
    io.release(&live.into_iter().flat_map(|(_,pins)| pins).collect::<Vec<_>>(),&mut vec![]);
    assert!(io.spans.entries.is_empty());
    for (paid,expected) in history {
        for (v,file) in files.iter().enumerate() {
            for i in 0..64 {
                let ask = Span::new(file.source(),i..i+1);
                let mut hits = vec![];
                paid.overlaps(&ask,&mut hits);
                assert_eq!(hits.len(),usize::from(expected[v][i as usize] > 0));
            }
        }
    }
}

#[test]
fn a_failed_join_wakes_both_siblings_but_skips_a_flight_in_its_padding() {
    let source = FILE.source();
    let files = FxHashMap::from_iter([(source,FILE.into())]);
    let mut io = Io::<Toy>::default();
    let mut retired = vec![];
    let mut users = SmallVec::new();
    let mut siblings = vec![];
    let mut inner = vec![];
    // The outer submission skips 2..4. Another region subsequently
    // asks for that gap and gets a separate flight before either lands.
    let mut fly = |start,next,pins:&mut Pins<Toy>| {
        let mut edge = Edge::Device(Span::new(source,start..start+2),Default::default(),usize::MAX);
        io.pin(&mut edge,&files,pins);
        let pos = (start,start);
        let e = io.spans.get_mut(&(source,start));
        e.users.push(pos);
        e.status = Status::Flying(pos,next);
        io.flying.insert(pos,1);
        edge
    };
    let left = fly(0,4,&mut siblings);
    let right = fly(4,6,&mut siblings);
    let gap = fly(2,4,&mut inner);
    let span = Span::new(source,0..6);
    io.settle(Backing { span:span.clone(),bytes:Err(Failure::Dropped(span)),_charge:None },
              &mut users,&mut retired);
    assert_eq!(&users[..],&[(0,0),(4,4)]);
    assert_eq!(io.spans.cover(),[Span::new(source,2..4)]);
    assert!(!io.resolve(&gap));

    // Retry before either notified sibling runs or releases its pins.
    let mut retry = Edge::Device(Span::new(source,0..2),Default::default(),usize::MAX);
    io.pin(&mut retry,&files,&mut inner);
    assert!(!retry.ready());
    for edge in [left,right] { assert!(matches!(edge.bytes(),Err(Failure::Dropped(_)))); }
    io.release(&siblings,&mut retired);
    users.clear();
    io.settle(Backing { span:Span::new(source,2..4),bytes:Ok(Arc::from([2,3])),_charge:None },
              &mut users,&mut retired);
    assert_eq!(&users[..],&[(2,2)]);
    assert!(io.resolve(&gap));
    assert_eq!(&*gap.bytes().unwrap(),&[2,3]);
    io.release(&inner,&mut retired);
    assert!(io.spans.cover().is_empty());
    assert!(io.flying.is_empty());
}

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
    io.release(vec![(span.clone(),answer)],&mut retired);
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
    io.release(vec![(span,answer)],&mut retired);
    let before = io.spans[&(source,0)].binding;
    io.finish(0,&mut retired);
    assert_eq!(io.spans[&(source,0)].binding,before, "only the last borrower should edit the extent");

    // A new lease asks for a subrange before the last borrower returns.
    io.owners |= 1;
    let mut pins = vec![];
    io.pin(&mut Edge::Device(Span::new(source,1..3),Default::default(),usize::MAX),&FxHashMap::default(),&mut pins);
    io.release(pins,&mut retired);
    io.owners |= 0b100;
    let mut pins = vec![];
    io.pin(&mut Edge::Device(Span::new(source,1..3),Default::default(),usize::MAX),&FxHashMap::default(),&mut pins);
    io.release(pins,&mut retired);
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
    io.release(pins.drain(105..210).collect(),&mut vec![]);
    assert_eq!(before,std::ptr::from_ref(&io.spans.by_source.source(source)[1023-105]));
    io.release(pins.drain(..105).collect(),&mut vec![]);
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
    io.release(old,&mut retired);
    assert_eq!(io.spans.cover(),[Span::new(source,1..3)]);
    io.release(pins,&mut retired);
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
    io.release(pins.drain(10..200).collect(),&mut vec![]);
    let ask = Span::new(source,150..151);
    let mut matches = vec![];
    io.spans.publish().overlaps(&ask,&mut matches);
    assert!(matches.is_empty());
    snapshot.overlaps(&ask,&mut matches);
    assert_eq!(matches,[ask]);
}

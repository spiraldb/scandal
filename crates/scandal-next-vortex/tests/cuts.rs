use std::ops::Range;
use std::sync::{Arc,Mutex};

use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::lattice::{Bytes, Engine, Facts, Lattice, Object, Serial};
use scandal_next::plan::{Children, ColumnPlan, Cuts, Input, Inputs, Need, Plan, Shape, Step};
use scandal_next::scan::{Query, Wanted};
use scandal_next_core::seam::{Ask, Frontier, Made, Region, Span, Standing, Standings, Work};
use scandal_next_vortex::open;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_pco::Pco;
use vortex_zstd::Zstd;

#[test]
fn compressed_pages() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    vortex_zstd::initialize(&session);
    let mut ctx = ExecutionCtx::new(session.clone());
    let values = PrimitiveArray::from_iter(0..524288i64);
    let zstd = Zstd::from_primitive(&values,1,131072,&mut ctx)?;
    let pco = Pco::from_primitive(values.as_view(),1,131072,&mut ctx)?;
    let whole = Zstd::from_primitive(&values,1,524288,&mut ctx)?;
    let codes = PrimitiveArray::from_iter(0..524288u32);
    let framed = Zstd::from_primitive(&codes,1,131072,&mut ctx)?;
    let dict = DictArray::try_new(codes.into_array(),whole.clone().into_array())?;
    let framed = DictArray::try_new(framed.into_array(),values.clone().into_array())?;
    let table = StructArray::from_fields(&[("z",zstd.into_array()),("p",pco.into_array()),("i",values.into_array()),("w",whole.into_array()),("d",dict.into_array()),("f",framed.into_array())])?;
    let bytes = block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let flat = Arc::new(FlatLayoutStrategy::default());
        let options = session.write_options().disable_editions()
            .with_strategy(Arc::new(TableStrategy::new(flat.clone(),flat)));
        let mut out = ByteBufferMut::empty();
        options.write(&mut out,table.into_array().to_array_stream()).await.unwrap();
        out.freeze()
    });
    let get = |s:scandal_next::plan::Span| bytes.slice_unaligned(s.offset as usize..s.offset as usize + s.len as usize);
    let plan = scandal_next::seam::load(&open(0,bytes.len() as u64,&session),&session,|s| Ok(get(s)))?;
    let inline = std::env::var("FLAT_LAYOUT_INLINE_ARRAY_NODE").is_ok_and(|v| v == "1");
    for i in 0..6 {
        let field = plan.field(i)?;
        let Shape::Leaf(leaf) = field.shape() else { panic!("expected flat column") };
        let [Need::Bytes(s)] = leaf.inputs() else { panic!() };
        let Step::Ready(opened,_) = leaf.open(&Inputs(&[Input::Bytes(get(*s))]))? else { panic!() };
        let expected = if i == 2 { Cuts::Anywhere } else if i == 3 || i == 4 { Cuts::Whole } else { Cuts::At(Arc::from([131072,262144,393216])) };
        assert_eq!(leaf.cuts(None),if inline { expected.clone() } else { Cuts::Unknown });
        let cuts = leaf.cuts(Some(&opened));
        assert_eq!(cuts,expected,"field {i}");
        if let Cuts::At(ends) = cuts {
            let Cuts::At(again) = leaf.cuts(Some(&opened)) else { panic!() };
            assert!(Arc::ptr_eq(&ends,&again),"rebuilt frame index for field {i}");
        }
    }
    if !inline {
        // A dictionary landing first cannot change coverage or commit
        // the rows of the other columns to a decode before division.
        let codes = plan.field(2)?;
        let dict = Arc::new(ColumnPlan::dict(codes.clone(),codes)?);
        let columns = Children::resident(vec![plan.field(0)?,plan.field(1)?,dict,plan.field(3)?,plan.field(4)?,plan.field(5)?]);
        let group = Arc::new(Plan::group(plan.rows(),plan.dtype().clone(),columns)?);
        let emit = Path::project(plan.dtype(),(0..3).map(|i| FieldOrdinal(i).into()).collect())?;
        let query = Query { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
        let mut l = Lattice::new(b"dict",group,query,session.clone())?;
        l.sources.push(Object {name:vec![0],revision:vec![0]});
        let (rows,mut f) = l.open();
        let region = Region { rows };
        let next = |f:&mut Facts,made:&[_]| l.next(&region,f,made,&Pressure);
        assert!(matches!(next(&mut f,&[]),Ask::Enter(_)));
        let Ask::Enter(pack) = next(&mut f,&[]) else { panic!() };
        let Ask::Slots(all) = next(&mut f,&[]) else { panic!() };
        let &(scope,slot,_) = all.iter().find(|(_,s,_)|
            matches!(pack.layout().get(*s).unwrap().work,Work::Cell(_))).unwrap();
        let (_,mut leaves) = l.open();
        assert!(matches!(next(&mut leaves,&[]),Ask::Enter(_)));
        assert!(matches!(next(&mut leaves,&[]),Ask::Enter(_)));
        assert!(matches!(next(&mut leaves,&[]),Ask::Slots(_)));
        let opened = (0..3).map(|i| {
            let col = plan.field(i).unwrap();
            let Shape::Leaf(leaf) = col.shape() else { panic!() };
            let [Need::Bytes(s)] = leaf.inputs() else { panic!() };
            let Step::Ready(v,_) = leaf.open(&Inputs(&[Input::Bytes(get(*s))])).unwrap() else { panic!() };
            scandal_next_core::seam::Value::new(v)
        }).collect::<Vec<_>>();
        let done = all.iter().filter(|(_,s,_)| *s != slot).zip(&opened)
            .map(|(&(scope,slot,_),value)| Made {scope,slot,value:Ok(value),ns:0}).collect::<Vec<_>>();
        assert!(matches!(next(&mut leaves,&done),Ask::Divide(262144)));
        let value = scandal_next_core::seam::Value::new(Arc::new(()) as scandal_next::plan::Value);
        let made = Made {scope,slot,value:Ok(&value),ns:0};
        assert!(matches!(next(&mut f,&[made]),Ask::Wait));
    }
    let pieces = 4;
    // Both the plain Zstd frame and the dictionary with Zstd values
    // must expose one shared materialization to the two output pieces.
    for (idle,width,regions,chunked,last) in [
        (false,3,1,false,2),(true,4,2,false,3),(true,4,2,false,4),
        (true,3,pieces,false,2),(true,3,pieces,true,2),
    ] {
        let plan = if chunked {
            let parts = [0..262144i64,262144..524288].map(|r| ColumnPlan::resident(PrimitiveArray::from_iter(r).into_array()));
            let values = Arc::new(ColumnPlan::concat(parts[0].dtype().clone(),parts.into())?);
            let columns = Children::resident(vec![plan.field(0)?,plan.field(1)?,values,plan.field(3)?,plan.field(4)?,plan.field(5)?]);
            Arc::new(Plan::group(plan.rows(),plan.dtype().clone(),columns)?)
        } else { (*plan).clone() };
        let emit = Path::project(plan.dtype(),(0..width-1).chain([last]).map(|i| FieldOrdinal(i).into()).collect())?;
        let query = Query { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
        let mut l = Lattice::new(b"cuts",plan,query,session.clone())?;
        l.sources.push(Object {name:vec![0],revision:vec![0]});
        let trace = Trace(l,idle,Mutex::default());
        let out = Serial {clock:&||0,pick:None,fetch:&mut |_,s|
            Ok(Bytes(bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)))
        }.run(&trace).unwrap();
        let mut start = 0;
        let mut frames = 0;
        let mut shared_page = None;
        for batch in out.batches {
            let batch = batch.unwrap();
            let array = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx)?;
            let end = start+array.len();
            for i in 0..width {
                if i == 3 {
                    let page = array.unmasked_field(i).children_iter().next().unwrap();
                    assert!(page.is::<vortex_array::arrays::Primitive>());
                    assert_eq!(*shared_page.get_or_insert(page.addr()),page.addr());
                }
                let col = array.unmasked_field(i).clone().execute::<PrimitiveArray>(&mut ctx)?;
                assert!(col.to_buffer::<i64>().iter().copied().eq(start as i64..end as i64));
                // Both decompressors visit precisely the intersected units.
                let unit = match i { 0 | 1 => 131072, 3 => 524288, _ => continue };
                if i != 3 || start == 0 { frames += end.div_ceil(unit) - start/unit; }
            }
            start = end;
        }
        assert_eq!(start,524288);
        let (turns,declared,decodes) = *trace.2.lock().unwrap();
        assert_eq!(frames,8+usize::from(width == 4));
        assert_eq!(out.counts.reads,(width-usize::from(chunked)) as u64);
        // A shared decode is declared in every child but made once.
        let shared = if width == 4 { regions-1 } else { 0 };
        let opens = declared + shared - out.counts.hits as usize;
        assert_eq!(opens,width + usize::from(chunked));
        assert_eq!(out.counts.recipes,(opens + decodes - shared + regions + usize::from(width == 4)*regions) as u64);
        assert_eq!(out.counts.regions,regions as u64);
        if !idle { assert_eq!(turns,1); }
        assert_eq!(decodes,width*regions);
        eprintln!("idle={idle} width={width} opens={opens} decodes={decodes} turns={turns} frames={frames} {:?}",out.counts);
    }
    Ok(())
}

struct Trace(Lattice,bool,Mutex<(usize,usize,usize)>);
struct Idle<'a>(&'a dyn Standings);

impl Standings for Idle<'_> {
    fn pressure(&self) -> usize { 7 }
    fn division_cost(&self) -> Option<u64> { Some(1000) }
    fn link(&self) -> scandal_next_core::Estimate { self.0.link() }
    fn cost(&self, spans:&[Span]) -> i128 { self.0.cost(spans) }
    fn standing(&self, scope:u16, slot:u32) -> Option<Standing> { self.0.standing(scope,slot) }
}

impl Frontier<Engine> for Trace {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { self.0.open() }
    fn split(&self,r:&Region,f:Facts,at:u64) -> (Facts,Facts) { self.0.split(r,f,at) }
    fn next(&self,r:&Region,f:&mut Facts,m:&[Made<'_,Engine>],v:&dyn Standings) -> Ask<Engine> {
        let idle = Idle(v);
        let ask = self.0.next(r,f,m,if self.1 { &idle } else { v });
        if let Ask::Enter(scope) = &ask {
            let mut counts = self.2.lock().unwrap();
            let layout = scope.layout();
            counts.0 += usize::from(!layout.is_empty());
            for i in 0..layout.len() {
                match layout.get(i as u32).unwrap().work {
                    Work::Open(_) => counts.1 += 1,
                    Work::Decode(_) => counts.2 += 1,
                    _ => {}
                }
            }
        }
        ask
    }
}


struct Pressure;
impl Standings for Pressure {
    fn pressure(&self) -> usize { 7 }
    fn division_cost(&self) -> Option<u64> { Some(1000) }
    fn link(&self) -> scandal_next_core::Estimate { Default::default() }
    fn cost(&self,_:&[Span]) -> i128 { 0 }
    fn standing(&self,_:u16,_:u32) -> Option<Standing> { None }
}

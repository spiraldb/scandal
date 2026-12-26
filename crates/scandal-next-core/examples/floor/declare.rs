//! One scripted frontier for the control's piece graph.
use std::ops::Range;
use std::sync::Arc;
use scandal_next_core::seam::{Ask, Buffer, Frontier, Input, Inputs, Kinds, Layout, Made, Name, Node,
    Recipes, Region, Selection, Span, Step, Value, Work};
use super::shape::{self, Kind, Shape, mix, read_value, seal, spin};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Floor;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Rows(Range<u64>);

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(rows) }
    fn count(&self) -> u64 { self.0.end.saturating_sub(self.0.start) }
    fn first(&self,n: u64) -> Self { Self(self.0.start..self.0.start+n.min(self.count())) }
    fn clip(&self,r: &Range<u64>) -> Self { Self(self.0.start.max(r.start)..self.0.end.min(r.end)) }
    fn meets(&self,r: &Range<u64>) -> bool { self.clip(r).count()!=0 }
    fn and(&self,other: &Self) -> Self { self.clip(&other.0) }
}

// The oracle fingerprints extents. A slice of synthetic zeroes needs only a length.
#[derive(Clone)]
pub struct Zeroes(pub usize);
impl Buffer for Zeroes {
    fn len(&self) -> usize { self.0 }
    fn slice(&self,r: Range<usize>) -> Self { assert!(r.end<=self.0); Self(r.len()) }
    fn concat(parts: &[Self]) -> Self { Self(parts.iter().map(Self::len).sum()) }
}
impl Kinds for Floor {
    type Bytes = Zeroes;
    type Scratch = ();
    type Selection = Rows;
    type Error = ();
}

pub struct Table(pub Arc<shape::Plan>,pub u64);

#[derive(Default,Copy,Clone)]
pub struct Facts {
    dictionary: bool,
    laid: bool,
    next: usize,
    waiting: usize,
}

struct Run(Arc<shape::Plan>,u64,bool);

fn extent(layout: &mut Layout,s: shape::Span) -> Span {
    let source = layout.source(Name { object: &s.object.to_le_bytes(),revision: b"1" });
    Span::new(source,s.start..s.end)
}

impl Frontier<Floor> for Table {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { (0..self.1*self.0.shape.rows(),Facts::default()) }
    fn split(&self,_:&Region,f:Facts,_:u64) -> (Facts,Facts) { (f,f) }

    fn next(&self,r:&Region,f:&mut Facts,made:&[Made<'_,Floor>], _: &dyn scandal_next_core::seam::Standings) -> Ask<Floor> {
        let desc = &self.0;
        let shape = desc.shape;
        let rows = r.rows.clone();
        let (pos,end) = (rows.start/shape.rows(),rows.end/shape.rows());
        let group = if shape==Shape::Dict && !f.dictionary { 8 } else { 1 };
        if end-pos>group {
            return Ask::Cut((pos+(end-pos).div_ceil(group)/2*group)*shape.rows());
        }
        if group==8 {
            let node = Node::root(b"dict");
            let mut layout = Layout::new(0,node.id(),rows.clone());
            for pair in desc.cells.chunks_exact(2) {
                let span = extent(&mut layout,shape.span(pos/8,pair[0].bytes.unwrap()));
                layout.slot(Work::Open(node.declare()),rows.clone(),&[],&[span]);
            }
            f.dictionary = true;
            return Ask::Enter(layout.with(Box::new(Run(desc.clone(),pos,true))));
        }
        if !f.laid {
            let node = Node::root(b"floor");
            let mut layout = Layout::new(1,node.id(),rows.clone());
            layout.seal();
            let mut inputs = vec![];
            for p in &desc.pieces {
                inputs.clear();
                inputs.extend(p.inputs.iter().map(|&i| Input { scope:1,slot:i.into(),required:true }));
                if p.kind==Kind::Batch && f.dictionary {
                    inputs.extend((0..4).map(|slot| Input { scope:0,slot,required:true }));
                }
                let span = p.bytes.map(|b| extent(&mut layout,shape.span(pos,b)));
                let work = if p.kind==Kind::Batch { Work::Emit } else { Work::Cell(node.declare()) };
                layout.slot(work,rows.clone(),&inputs,span.as_slice());
            }
            f.laid = true;
            return Ask::Enter(layout.with(Box::new(Run(desc.clone(),pos,false))));
        }
        f.waiting -= made.len();
        if f.waiting!=0 { return Ask::Wait; }
        let mask = Rows(rows.clone()).first(shape.rows()/100);
        if f.next==desc.pieces.len() {
            let out = if shape==Shape::Wide { mask } else { Rows(rows) };
            return Ask::Close(out,Some((1,f.next as u32-1)));
        }
        let start = f.next;
        let mut ask = vec![];
        if start==0 && f.dictionary {
            let base = pos/8*8;
            let group = Rows(base*shape.rows()..(base+8).min(self.1)*shape.rows());
            ask.extend((0..4).map(|i| (0,i,group.clone())));
        }
        for (i,p) in desc.pieces.iter().enumerate().skip(start) {
            // A read becomes known only after its prerequisites have run.
            if p.bytes.is_some() && p.inputs.iter().any(|&slot| slot as usize>=start) { break; }
            if !p.within {
                let under = if p.under>0 { mask.clone() } else { Rows(rows.clone()) };
                ask.push((1,i as u32,under));
            }
            f.next += 1;
        }
        f.waiting = ask.len();
        Ask::Slots(ask)
    }
}

impl Recipes<Floor> for Run {
    fn run(&self,slot:u32,args:Inputs<'_,Floor>) -> Result<Step,()> {
        let Self(graph,pos,dict) = self;
        let shape = graph.shape;
        let index = slot as usize;
        if *dict {
            let p = &graph.cells[2*index+1];
            spin(p.cost);
            return Ok(Step::Ready(Value::new(graph.cell_value(pos/8,p.ordinal as u32)),0));
        }
        let p = &graph.pieces[index];
        if let Some(bytes) = p.bytes {
            let span = shape.span(*pos,bytes);
            assert_eq!(args.bytes[0].len() as u64,span.end-span.start);
            return Ok(Step::Ready(Value::new(read_value(span)),0));
        }
        let mut sum = 0u64;
        for (i,value) in args.values.iter().enumerate() {
            let tag = p.inputs.get(i).map_or_else(|| 1000+(i-p.inputs.len()) as u64,|&v| v as u64);
            sum = sum.wrapping_add(mix(*value.unwrap().downcast_ref::<u64>().unwrap(),tag));
        }
        let seen = args.bytes.len();
        spin(if seen==0 { p.cost } else { p.inside[seen-1].1 });
        for (at,&(read,_)) in p.inside.iter().enumerate() {
            let span = shape.span(*pos,graph.pieces[read as usize].bytes.unwrap());
            if seen==at {
                let source = Name { object: &span.object.to_le_bytes(),revision: b"1" }.source();
                return Ok(Step::More(vec![Span::new(source,span.start..span.end)]));
            }
            assert_eq!(args.bytes[at].len() as u64,span.end-span.start);
            sum = sum.wrapping_add(mix(read_value(span),2000+at as u64));
        }
        Ok(Step::Ready(Value::new(seal(sum,index as u64)),0))
    }
}

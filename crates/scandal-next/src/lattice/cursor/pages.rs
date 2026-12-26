//! The flat-file slice. Each column owns its physical ends. A row
//! interval has one input page per field, even when no ends coincide.
use super::*;
use crate::plan::{self, AnyCell, Inputs, Input, Need, Piece, Step};
use scandal_next_core::seam::Node;
use vortex_array::{Canonical, ExecutionCtx, IntoArray};
use vortex_array::arrays::ChunkedArray;
use crate::condition::Dictionary;


pub(super) fn page_at(column: &Column, at: u64) -> usize {
    column.2.partition_point(|p| p.rows.end <= at)
}

fn inputs(needs: &[Need], read: &Read<'_>) -> Vec<Input> {
    needs.iter().map(|n| match n {
        Need::Bytes(span) => Bytes(read(*span)).input(),
        Need::Value(cell) => Input::Value(cell.ready().expect("nonresident dependency")),
    }).collect()
}

impl Lattice {
    pub(super) fn columns_of(&self, plan: &crate::plan::Plan, counts:&[Counts]) -> VortexResult<Vec<Column>> {
        let root = Node::root(&self.name);
        let groups = match plan.shape() {
            Shape::Struct { .. } => vec![],
            Shape::Concat { row_ends,.. } => (0..row_ends.len()).map(|i| plan.get(i)).collect::<VortexResult<_>>()?,
            _ => unimplemented!("flat groups"),
        };
        self.query.columns.iter().zip(counts).map(|(field,count)| {
            assert_eq!(field.path.len(),1);
            let index = field.path[0].0;
            let col = if groups.is_empty() { plan.field(index)? } else {
                let chunks = groups.iter().map(|g| g.field(index)).collect::<VortexResult<_>>()?;
                Arc::new(ColumnPlan::concat(field.dtype.clone(),chunks)?)
            };
            let data = codes(&col);
            let ends = match data.shape() {
                Shape::Concat { row_ends,.. } => row_ends.clone(),
                Shape::Leaf(_) | Shape::Packed(_) => Arc::from([col.rows()]),
                _ => unimplemented!("flat column"),
            };
            let mut start = 0;
            let pages = ends.iter().map(|&end| {
                let rows = start..end;
                start = end;
                Slot::new(rows)
            }).collect();
            Ok((root.declare(),col,pages,OnceLock::new(),count.clone()))
        }).collect()
    }

    pub(super) fn table(&self, cell:&dyn AnyCell, read:&Read<'_>) -> Option<Arc<ZoneTable>> {
        let value = cell.ready().or_else(|| {
            let args = inputs(cell.inputs(),read);
            let Step::Ready(value,_) = cell.parse_in(&Inputs(&args),Some(self.ctx.session())).ok()?
                else { return None };
            Some(value)
        })?;
        value.downcast().ok()
    }

    pub(super) fn decode_page(&self, column:&Column, plan:&ColumnPlan, start:u64,
        selected:RowSet, read:&Read<'_>) -> VortexResult<Decoded> {
        let mut ctx = self.ctx.clone();
        let mut array = chunk(plan,start,&selected,read,&mut ctx,&mut vec![])?;
        if let Shape::Dict { values,.. } = column.1.shape() {
            let dict = column.3.get_or_init(|| {
                Ok(resolve(&values.entries().erase(),read,&ctx,&mut vec![])?.downcast().unwrap())
            }).as_ref().map_err(Clone::clone)?;
            array = dict.select(dict.checked(array,&mut ctx)?)?;
        }
        Ok(Mutex::new(Some((selected,array))))
    }
}


pub(super) fn codes(column:&Arc<ColumnPlan>) -> &Arc<ColumnPlan> {
    match column.shape() {
        Shape::Dict { codes,.. } => codes,
        _ => column,
    }
}


// A packed node states no interior ends until its bytes arrive. Its
// materialized children and their shared cells live for this one take.
type Cells = Vec<(Arc<dyn AnyCell>,plan::Value)>;

fn resolve(cell:&Arc<dyn AnyCell>,read:&Read<'_>,ctx:&ExecutionCtx,cells:&mut Cells) -> VortexResult<plan::Value> {
    if let Some(value) = cell.ready() { return Ok(value) }
    if let Some((_,v)) = cells.iter().find(|(key,_)| Arc::ptr_eq(key,cell)) { return Ok(v.clone()) }
    let args = cell.inputs().iter().map(|n| Ok(match n {
        Need::Bytes(span) => Bytes(read(*span)).input(),
        Need::Value(c) => Input::Value(resolve(c,read,ctx,cells)?),
    })).collect::<VortexResult<Vec<_>>>()?;
    let Step::Ready(v,_) = cell.parse_in(&Inputs(&args),Some(ctx.session()))?
        else { unimplemented!("cell discovery") };
    cells.push((cell.clone(),v.clone()));
    Ok(v)
}

fn chunk(plan:&ColumnPlan, base:u64, rows:&RowSet, read:&Read<'_>, ctx:&mut ExecutionCtx,
         cells:&mut Cells) -> VortexResult<ArrayRef> {
    match plan.shape() {
        Shape::Packed(cell) => {
            let data = resolve(&cell.erase(),read,ctx,cells)?;
            chunk(data.downcast_ref::<Arc<ColumnPlan>>().unwrap(),base,rows,read,ctx,cells)
        }
        Shape::Concat { row_ends,.. } => {
            let mut start = base;
            let mut arrays = vec![];
            for (i,end) in row_ends.iter().enumerate() {
                if rows.overlaps_range(start..base+end) {
                    arrays.push(chunk(plan.get(i)?.as_ref(),start,rows,read,ctx,cells)?);
                }
                start = base+end;
            }
            Ok(ChunkedArray::try_new(arrays,plan.dtype().clone())?.into_array())
        }
        Shape::Dict { codes,values } => {
            let indices = chunk(codes,base,rows,read,ctx,cells)?;
            let dict = resolve(&values.entries().erase(),read,ctx,cells)?.downcast::<Dictionary>().unwrap();
            dict.select(dict.checked(indices,ctx)?)
        }
        Shape::Leaf(leaf) => {
            let args = inputs(leaf.inputs(),read);
            let Step::Ready(opened,_) = leaf.open(&Inputs(&args))? else { unimplemented!("More") };
            let n = plan.rows();
            let mask = rows.slice_to_mask(base..base+n).expect("page mask");
            let count = mask.true_count();
            let whole = leaf.cuts(Some(&opened)) != plan::Cuts::Anywhere;
            let piece = Piece { opened, rows:0..n, mask };
            let array = leaf.codec().decode_erased(&[piece],ctx)?;
            vortex_error::vortex_ensure!(array.dtype()==plan.dtype() && array.len()==count, "invalid decoded page");
            Ok(if whole { array.execute::<Canonical>(ctx)?.into_array() } else { array })
        }
        _ => unimplemented!("flat packed column"),
    }
}

pub(super) fn demands(plan:&ColumnPlan, spans:&mut Vec<Span>) {
    match plan.shape() {
        Shape::Leaf(leaf) => needs(leaf.inputs(),spans),
        Shape::Packed(cell) => needs(cell.erase().inputs(),spans),
        Shape::Concat { row_ends,.. } => {
            for i in 0..row_ends.len() { demands(&plan.get(i).unwrap(),spans); }
        }
        Shape::Dict { codes, values } => {
            demands(codes,spans);
            needs(values.entries().erase().inputs(),spans);
        }
        _ => unimplemented!("dense group chunk"),
    }
}

pub(super) fn needs(inputs:&[Need], spans:&mut Vec<Span>) {
    for input in inputs {
        match input {
            Need::Bytes(span) => spans.push(*span),
            Need::Value(cell) => needs(cell.inputs(),spans),
        }
    }
}

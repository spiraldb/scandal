//! The flat-file slice. Each column owns its physical ends. A row
//! interval has one input page per field, even when no ends coincide.
use super::*;
use crate::plan::{self, AnyCell, Inputs, Input, Need, Piece, Step};
use scandal_next_core::seam::Node;
use vortex_array::{Canonical, IntoArray};
use vortex_mask::Mask;

pub(super) fn page_at(column: &Column, at: u64) -> usize {
    column.2.partition_point(|p| p.rows.end <= at)
}

pub(super) fn overlaps(strips: &[Strip], rows: &Range<u64>) -> Range<usize> {
    strips.partition_point(|s| s.0.rows.end <= rows.start)
        ..strips.partition_point(|s| s.0.rows.start < rows.end)
}

fn inputs(needs: &[Need], read: &Read<'_>) -> Vec<Input> {
    needs.iter().map(|n| match n {
        Need::Bytes(span) => Bytes(read(*span)).input(),
        Need::Value(cell) => Input::Value(cell.ready().expect("nonresident dependency")),
    }).collect()
}

impl Lattice {
    pub(super) fn columns(&self) -> Vec<Column> {
        let root = Node::root(&self.name);
        self.query.columns.iter().map(|field| {
            assert_eq!(field.path.len(),1);
            let col = self.plan.field(field.path[0].0).unwrap();
            let data = codes(&col);
            let ends = match data.shape() {
                Shape::Concat { row_ends,.. } => row_ends.clone(),
                Shape::Leaf(_) => Arc::from([col.rows()]),
                _ => unimplemented!("flat column"),
            };
            let mut start = 0;
            let pages = ends.iter().map(|&end| {
                let rows = start..end;
                start = end;
                Slot::new(rows)
            }).collect();
            (root.declare(),col,pages,OnceLock::new())
        }).collect()
    }

    pub(super) fn proofs(&self, columns:&[Column], col:usize, read:&Read<'_>)
        -> Vec<(ConditionId,RowSet,RowSet)> {
        let tests: Vec<_> = self.query.conditions.iter()
            .filter(|c| c.input.columns.contains(&col)).collect();
        if tests.is_empty() { return vec![] }
        let path = &self.query.columns[col].path;
        let mut ctx = self.ctx.clone();
        let tables = self.plan.zone_cells(path,false).chain(columns[col].1.zone_cells(&[],false))
            .filter_map(|(_,cell)| self.table(&*cell,read)).collect::<Vec<_>>();
        tests.into_iter().map(|c| {
            let mut accept = RowSet::empty();
            let mut reject = RowSet::empty();
            for table in &tables {
                let proof = c.prove(0..self.plan.rows(),&[(path,table)],&mut ctx).unwrap();
                accept = accept.union(&proof.accept);
                reject = reject.union(&proof.reject);
            }
            (c.id(),accept,reject)
        }).collect()
    }

    fn table(&self, cell:&dyn AnyCell, read:&Read<'_>) -> Option<Arc<ZoneTable>> {
        let value = cell.ready().or_else(|| {
            let args = inputs(cell.inputs(),read);
            let Step::Ready(value,_) = cell.parse_in(&Inputs(&args),Some(self.ctx.session())).ok()?
                else { return None };
            Some(value)
        })?;
        value.downcast().ok()
    }

    pub(super) fn decode(&self, column:&Column, index:usize, selection:Option<RowSet>, read:&Read<'_>)
        -> (RowSet,Option<ArrayRef>) {
        let rows = column.2[index].rows.clone();
        let selected = selection.unwrap_or_else(|| RowSet::from_range(rows.clone()));
        if selected.is_empty() { return (selected,None) }
        let data = codes(&column.1);
        let plan = match data.shape() {
            Shape::Concat { .. } => data.get(index).unwrap(),
            _ => data.clone(),
        };
        let Shape::Leaf(leaf) = plan.shape() else { unimplemented!("one flat page") };
        let args = inputs(leaf.inputs(),read);
        let Step::Ready(opened,_) = leaf.open(&Inputs(&args)).unwrap() else { unimplemented!("More") };
        let n = rows.end-rows.start;
        let mask = if selected.len()==n { Mask::new_true(n as usize) }
                   else { selected.slice_to_mask(rows).unwrap() };
        let whole = leaf.cuts(Some(&opened)) != plan::Cuts::Anywhere;
        let piece = Piece { opened, rows:0..n, mask };
        let mut ctx = self.ctx.clone();
        let mut array = leaf.codec().decode_erased(&[piece],&mut ctx).unwrap();
        assert_eq!(array.dtype(),plan.dtype());
        assert_eq!(array.len() as u64,selected.len());
        if whole { array = array.execute::<Canonical>(&mut ctx).unwrap().into_array() }
        if let Shape::Dict { values,.. } = column.1.shape() {
            let dict = column.3.get_or_init(|| {
                let cell = values.entries().erase();
                let args = inputs(cell.inputs(),read);
                let Step::Ready(value,_) = cell.parse_in(&Inputs(&args),Some(self.ctx.session())).unwrap()
                    else { unimplemented!("dictionary discovery") };
                value.downcast().unwrap()
            });
            array = dict.select(dict.checked(array,&mut ctx).unwrap()).unwrap();
        }
        (selected,Some(array))
    }
}


fn codes(column:&Arc<ColumnPlan>) -> &Arc<ColumnPlan> {
    match column.shape() {
        Shape::Dict { codes,.. } => codes,
        _ => column,
    }
}

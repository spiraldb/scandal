//! Visit each file or row group only on its planning turn.
use super::*;
use std::sync::Weak;

pub(super) fn arguments(spans:Vec<Span>) -> Args { keyed(spans,&mut FxHashMap::default()).0 }

// Only the maker of a keyed input pays for its bytes, even on admission retry.
pub(super) fn keyed(spans: Vec<Span>, slots: &mut FxHashMap<Span, Weak<Slot<Bytes,Box<dyn FnOnce()+Send>>>>) -> (Args,usize) {
    let mut new_bytes = 0;
    let args = spans.into_iter().map(|s| {
        let slot = slots.entry(s).or_default();
        let cell = slot.upgrade().unwrap_or_else(|| {
            new_bytes += s.len as usize;
            let cell = Arc::new(Slot::new(s.offset..s.offset+u64::from(s.len)));
            *slot = Arc::downgrade(&cell);
            cell
        });
        (s,cell)
    }).collect();
    (args,new_bytes)
}

pub(super) type Tables = Vec<(Range<u64>, Vec<(usize, Arc<dyn AnyCell>)>)>;

impl Lattice {
    pub(super) fn groups_at_root(&self) -> Vec<(usize,u64)> {
        match self.plan.shape() {
            Shape::Struct { .. } => vec![(0,0)],
            Shape::Concat { row_ends,.. } => (0..row_ends.len())
                .filter_map(|i| {
                    let start = if i==0 { 0 } else { row_ends[i-1] };
                    (start<row_ends[i]).then_some((i,start))
                }).collect(),
            _ => unimplemented!("flat groups without deletes"),
        }
    }


    pub(super) fn zone_inputs(&self, root:&Plan, cols:&[Column], spans:&mut Vec<Span>) -> VortexResult<Option<Tables>> {
        let mut tables = vec![];
        let mut cold = vec![];
        let mut visit = |part:&Plan, start:u64, outer:bool| -> VortexResult<()> {
            let mut cells = vec![];
            for (i,col) in cols.iter().enumerate() {
                if !self.query.conditions.iter().any(|c| c.input.columns.contains(&i)) { continue }
                let path = &self.query.columns[i].path;
                let column = if outer { col.1.clone() } else { part.field(path[0].0)? };
                for (_,cell) in part.zone_cells(path,false).chain(column.zone_cells(&[],false)) {
                    if !outer && cell.ready().is_none() { continue }
                    let mut reads = vec![];
                    pages::needs(cell.inputs(),&mut reads);
                    if reads.is_empty() { cells.push((i,cell)) }
                    else { cold.push((i,cell,reads)) }
                }
            }
            if !cells.is_empty() { tables.push((start..start+part.rows(),cells)) }
            Ok(())
        };
        visit(root,0,true)?;
        if self.query.conditions.iter().next().is_some() && let Shape::Concat { row_ends,.. } = root.shape() {
            let mut start = 0;
            for (i,&end) in row_ends.iter().enumerate() {
                if start<end { visit(root.get(i)?.as_ref(),start,false)? }
                start = end;
            }
        }
        // The footer can already settle a test, or another test can
        // reject the entire file. Never subscribe to a map for those rows.
        if !cold.is_empty() {
            let proofs = self.judge(root.rows(),&tables,&vec![])?;
            let live = proofs.iter().fold(RowSet::from_range(0..root.rows()),
                |rows,(_,_,reject)| rows.difference(reject));
            if live.is_empty() { return Ok(None) }
            let mut extra = vec![];
            for (i,cell,reads) in cold {
                if proofs.iter().any(|(id,accept,_)| {
                    let test = self.query.conditions.get(*id);
                    test.is_usable() && test.input.columns.contains(&i) && !live.difference(accept).is_empty()
                }) {
                    spans.extend(reads);
                    extra.push((i,cell));
                }
            }
            if !extra.is_empty() {
                if let Some((range,cells)) = tables.first_mut() && *range==(0..root.rows()) {
                    cells.extend(extra);
                } else { tables.push((0..root.rows(),extra)) }
            }
        }
        Ok(Some(tables))
    }

    pub(super) fn judge(&self, _rows:u64, tables:&Tables, args:&Args) -> VortexResult<Tests> {
        let mut ctx = self.ctx.clone();
        let mut proofs:Tests = self.query.conditions.iter().map(|c|(c.id(),RowSet::empty(),RowSet::empty())).collect();
        for (range,cells) in tables {
            let tables: Vec<_> = cells.iter().filter_map(|(col,cell)| {
                let table = self.table(&**cell,&|s|io::bytes(args,s))?;
                Some((&self.query.columns[*col].path,table))
            }).collect();
            let zones:Vec<_> = tables.iter().map(|(path,table)| (*path,&**table)).collect();
            for (id,accept,reject) in &mut proofs {
                let proof = self.query.conditions.get(*id).prove(0..range.end-range.start,&zones,&mut ctx)?;
                *accept = accept.union(&proof.accept.shifted_forward(range.start)?);
                *reject = reject.union(&proof.reject.shifted_forward(range.start)?);
            }
        }
        Ok(proofs)
    }
}

/// A chunk can itself be chunked, including below the codes of a
/// dictionary. Hold the descriptions we visited for the later decode.
pub(super) fn page_inputs(plan: Arc<ColumnPlan>, spans: &mut Vec<Span>) -> VortexResult<Arc<ColumnPlan>> {
    match plan.shape() {
        Shape::Concat { row_ends,.. } => {
            let parts = (0..row_ends.len()).map(|i| page_inputs(plan.get(i)?,spans))
                .collect::<VortexResult<_>>()?;
            Ok(Arc::new(ColumnPlan::concat(plan.dtype().clone(),parts)?))
        }
        Shape::Dict { codes,values } => {
            let codes = page_inputs(codes.clone(),spans)?;
            pages::needs(values.entries().erase().inputs(),spans);
            Ok(Arc::new(ColumnPlan::dict(codes,values.clone())?))
        }
        Shape::Leaf(f) => { pages::needs(f.inputs(),spans); Ok(plan) }
        Shape::Packed(c) => { pages::needs(c.erase().inputs(),spans); Ok(plan) }
        Shape::Validity { .. } => vortex_error::vortex_bail!("unsupported cursor input: separate validity"),
        _ => unimplemented!("flat page"),
    }
}

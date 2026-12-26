//! Visit each file or row group only on its planning turn.
use super::*;
use std::sync::Weak;
use pages::{Arrived,Found,Shared};
use crate::plan::AnyCell;

pub(super) type Keys = FxHashMap<Span, Weak<Slot<Bytes,Box<dyn FnOnce()+Send>>>>;

// Only the maker of a keyed input pays for its bytes, even on admission retry.
pub(super) fn keyed(spans: Vec<Span>, slots: &mut Keys) -> (Args,usize) {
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

/// Pages that need one cell find it here while one of them holds it.
pub(super) fn shared(cells:Vec<Arc<dyn AnyCell>>,made:&mut FxHashMap<usize,Weak<Shared>>) -> Vec<Arc<Shared>> {
    cells.into_iter().map(|cell| {
        let slot = made.entry(Arc::as_ptr(&cell).cast::<()>() as usize).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let shared = Arc::new((cell,Mutex::default()));
            *slot = Arc::downgrade(&shared);
            shared
        })
    }).collect()
}

pub(super) type Tables = Vec<(Range<u64>, Vec<(usize, Arc<ZoneTable>)>)>;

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

    /// The tables at hand, and those of the whole file that some test still needs. None if no row can pass.
    pub(super) fn zone_inputs(&self,rows:u64,found:Found,at:&Arrived<'_>) -> VortexResult<Option<(Tables,Vec<(usize,Arc<dyn AnyCell>)>)>> {
        let (mut tables,mut cold) = (vec![],vec![]);
        for (range,cells) in found {
            let whole = range==(0..rows);
            let mut warm = vec![];
            for (i,cell) in cells {
                let mut spans = vec![];
                pages::needs(cell.inputs(),&mut spans,&mut vec![]);
                // The parts of a file repeat what its own table says
                // unless they came with a layout.
                if !whole && cell.ready().is_none() && spans.is_empty() { continue }
                match self.table(&cell,at) {
                    Some(table) => warm.push((i,table)),
                    None if whole && !at.missing.take().is_empty() => cold.push((i,cell)),
                    None => { at.missing.take(); }
                }
            }
            if !warm.is_empty() { tables.push((range,warm)) }
        }
        // The footer can already settle a test, or another test can
        // reject the entire file. Never subscribe to a map for those rows.
        if !cold.is_empty() {
            let proofs = self.judge(&tables)?;
            let live = proofs.iter().fold(RowSet::from_range(0..rows),
                |rows,(_,_,reject)| rows.difference(reject));
            if live.is_empty() { return Ok(None) }
            cold.retain(|(i,_)| proofs.iter().any(|(id,accept,_)| {
                let test = self.query.conditions.get(*id);
                test.is_usable() && test.input.columns.contains(i) && !live.difference(accept).is_empty()
            }));
        }
        Ok(Some((tables,cold)))
    }

    pub(super) fn judge(&self,tables:&Tables) -> VortexResult<Tests> {
        let mut ctx = self.ctx.clone();
        self.query.conditions.iter().map(|c| {
            let (mut accept,mut reject) = (RowSet::empty(),RowSet::empty());
            for (range,tables) in tables {
                let zones:Vec<_> = tables.iter().filter(|(i,_)|c.input.columns.contains(i))
                    .map(|(i,table)|(&self.query.columns[*i].path,&**table)).collect();
                if zones.is_empty() { continue }
                let proof = c.prove(0..range.end-range.start,&zones,&mut ctx)?;
                accept = accept.union(&proof.accept.shifted_forward(range.start)?);
                reject = reject.union(&proof.reject.shifted_forward(range.start)?);
            }
            Ok((c.id(),accept,reject))
        }).collect()
    }
}

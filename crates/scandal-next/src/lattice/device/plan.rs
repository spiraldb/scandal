//! Visit each file or row group only on its planning turn.
use super::*;
use crate::lattice::rank;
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

/// A child of the root, its addresses, and its place among those visited.
pub(super) type Group = (usize,Range<u64>,u64);

pub(super) type Tables = Vec<(Range<u64>, Vec<(usize, Arc<ZoneTable>)>)>;

impl Lattice {
    /// The files, or the groups of the only one, with their addresses and where they stand in the
    /// order of visits. A heap takes those with the best known keys first.
    pub(super) fn enter(&mut self,ordered:bool) -> VortexResult<Vec<Group>> {
        let mut keys = None;
        // A catalog over one file or directory adds no rows of its own.
        self.listed(&self.plan)?;
        while let Shape::Concat { row_ends,.. } = self.plan.shape() {
            self.listed(&self.plan)?;
            if let Some((path,_)) = &self.order && keys.is_none() {
                let at = Arrived::new(&|_|None,&self.ctx,&[]);
                keys = self.plan.zone_cells(path,false).find_map(|(_,cell)|self.table(&cell,&at));
            }
            if row_ends.len()!=1 { break }
            let inner = self.plan.get(0)?;
            if inner.is_dense() && keys.is_none() || !matches!(inner.shape(),Shape::Concat { .. }) { break }
            self.plan = inner;
        }
        let mut groups:Vec<Group> = match self.plan.shape() {
            Shape::Concat { row_ends,.. } => (0..row_ends.len())
                .map(|i|(i,if i==0 { 0 } else { row_ends[i-1] }..row_ends[i],0)).filter(|g|!g.1.is_empty()).collect(),
            _ => vec![(0,0..self.plan.rows(),0)],
        };
        if let Some((_,descending)) = &self.order && let Some(table) = keys && !ordered && self.limit==u64::MAX {
            let mut ctx = self.ctx.clone();
            let ends = table.row_ends().clone();
            groups.sort_by_cached_key(|(_,rows,_)| {
                let zones = ends.partition_point(|&e|e<=rows.start)..ends.len();
                zones.take_while(|&i|i==0 || ends[i-1]<rows.end).filter_map(|i| {
                    let zone = table.claim(i,&mut ctx).ok()?;
                    let key = rank::encode(&if *descending { zone.upper?.0 } else { zone.min? })?;
                    Some(if *descending { !key } else { key })
                }).min().unwrap_or(u64::MAX)
            });
        }
        let mut start = 0;
        for (_,rows,at) in &mut groups { *at = start; start += rows.end-rows.start; }
        Ok(groups)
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

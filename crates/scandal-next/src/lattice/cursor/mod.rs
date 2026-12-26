//! Cursor execution over the same bound scan as the lattice control.
use super::{Lattice, Output, Shape, ZoneTable};
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::IntegerSum;
use scandal_next_core::cursor::Cursor;
use std::sync::Arc;
use std::task::Poll;
use vortex_array::ArrayRef;

pub type Zones = Cursor<Arc<ZoneTable>, Option<AccumulatorSet>>;

impl Lattice {
    /// Whole visible, reorderable measure supplied by one resident table.
    pub fn zones(&self, workers: usize, ring: impl Fn(usize) + Send + Sync + 'static,
                 handoff_zones: usize) -> Zones {
        assert!(self.query.conditions.is_empty() && self.query.rows.is_none());
        assert!(matches!(self.plan.shape(), Shape::Struct { .. }));
        assert_eq!(self.limit, u64::MAX);
        let Output::Aggregate { keys, requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        assert!(keys.is_empty() && requests.len() == 1 && requests[0].func().is::<IntegerSum>());
        let field = requests[0].top_field_ordinal().unwrap();
        let table = self.plan.zone_cells(&[field],false)
            .find_map(|(_,cell)| cell.ready()?.downcast::<ZoneTable>().ok()).unwrap();
        assert_eq!(table.row_ends().last(), Some(&self.plan.rows()));
        let zones = 0..table.row_ends().len();
        Cursor::new((0..workers).map(|_| None).collect(), ring, table, zones, 10*handoff_zones)
    }

    pub fn poll_zones(&self, scan: &Zones, seat: usize) -> Poll<Result<bool,()>> {
        let Output::Aggregate { requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        scan.run_one(seat, |table, indices, state, _| {
            let mut ctx = self.ctx.clone();
            let acc = state.get_or_insert_with(|| AccumulatorSet::try_new(requests).unwrap());
            let ends = table.row_ends();
            for i in indices {
                let len = ends[i] - i.checked_sub(1).map_or(0, |j| ends[j]);
                let zone = table.claim(i, &mut ctx).unwrap();
                let partial = zone.partial(&requests[0],len,self.plan.rows()).unwrap();
                acc.merge_partial(0,&partial).unwrap();
            }
        }, |_,_| {})
    }

    pub fn zone_partials(scan: Zones) -> impl Iterator<Item=ArrayRef> {
        scan.into_seats().flatten().map(|mut state|
            state.flush_partials(group_by_field_names(0,1)).unwrap())
    }
}

#[cfg(test)]
mod tests;

//! Offer cuts before asking for evidence. A cut places the declarations
//! both sides can use. It issues no slot, including for a crossing leaf.
use super::*;
use crate::plan::{ColumnPlan,Need};
use crate::policy::BATCH_ROWS;
use crate::plan::AnyCell;

impl Lattice {
    pub(super) fn divide(&self, r: &Region, f: &mut Facts, view: &dyn Standings) -> VortexResult<Option<u64>> {
        if r.rows.end-r.rows.start < 2*self.batch.clamp(1,BATCH_ROWS) || self.limit != u64::MAX || self.query.expands() || f.end != r.rows.end
            || self.query.aggregate().is_some_and(|a| a.scalar())
            || !f.through.is_empty()
            || !f.visible(r.rows.clone()) || self.query.columns.is_empty() {
            return Ok(None)
        }
        let Some(cost) = view.division_cost() else { return Ok(None) };
        if f.slots.started_in(&r.rows) { return Ok(None) }
        let n = f.rows.count(r.rows.clone());
        let grain = self.batch.clamp(1,BATCH_ROWS);
        if n < 2*grain { return Ok(None) }
        let mid = f.rows.split_at(n/2,r.rows.clone());
        let group = f.path.last().unwrap();
        let base = group.at.rows.start;
        // After the first division of a group of fixed sliceable
        // leaves, every interior boundary has the same legal crossings
        // and price. All declarations already reach both children.
        let worth = |smaller:u64, crossings:usize| {
            let runs = crossings + usize::from(self.query.aggregate().is_some());
            let extra = grain.saturating_mul(runs as u64);
            let saved = smaller.saturating_mul(self.query.columns.len() as u64);
            saved.saturating_sub(extra).saturating_mul(3) > cost
        };
        if f.slots.fixed == Some(group.at.own) {
            return Ok(worth(n/2,group.children.len()).then_some(mid))
        }
        let nearest = |ends: &[u64]| {
            let i = ends.partition_point(|&end| end < mid-base);
            [i.checked_sub(1),Some(i)].into_iter().flatten()
                .filter_map(|j| ends.get(j).map(|e| base+e))
                .filter(|&at| r.rows.start < at && at < r.rows.end)
                .min_by_key(|at| at.abs_diff(mid))
        };
        let at = match group.plan.shape() {
            Shape::Concat { row_ends,.. } => nearest(row_ends),
            Shape::Struct { .. } => {
                let guarded = !f.undecided(self,r.rows.clone()).is_empty();
                let projected = |i| self.query.columns[..self.query.projected].iter().any(|p| p.path[0].0 == i);
                let legal = |at| group.children.iter().all(|(i,c)| {
                    let plan = c.physical();
                    match plan.shape() {
                        Shape::Concat { row_ends,.. } if row_ends.binary_search(&(at-base)).is_ok() => true,
                        _ if guarded && projected(*i) => false,
                        Shape::Leaf(leaf) => leaf.codec().sliceable(),
                        Shape::Concat { .. } => true,
                        _ => false,
                    }
                });
                if guarded && self.query.projected > 0 {
                    // The nearest end in each projected field need not be
                    // common. Search outwards on the shortest list of ends.
                    let ends = group.children.iter().filter(|(i,_)| projected(*i))
                        .filter_map(|(_,c)| c.ends()).min_by_key(|ends| ends.len());
                    let Some(ends) = ends else { return Ok(None) };
                    let i = ends.partition_point(|&e| base+e < mid);
                    let left = ends[..i].iter().rev().map(|e| base+e)
                        .take_while(|&at| at > r.rows.start).find(|&at| legal(at));
                    let right = ends[i..].iter().map(|e| base+e)
                        .take_while(|&at| at < r.rows.end).find(|&at| legal(at));
                    left.into_iter().chain(right).min_by_key(|at| at.abs_diff(mid))
                } else {
                    group.children.iter().filter_map(|(_,c)| nearest(c.ends()?))
                        .filter(|&at| legal(at)).min_by_key(|at| at.abs_diff(mid))
                        .or_else(|| legal(mid).then_some(mid))
                }
            }
            _ => None,
        };
        let Some(at) = at else { return Ok(None) };
        let smaller = f.rows.count(r.rows.start..at).min(f.rows.count(at..r.rows.end));
        if smaller < grain { return Ok(None) }
        // A cut inside a leaf adds a codec call and a grouped reduction
        // adds a partial table. Price each as a kernel run, as in worth_cut.
        let runs = group.children.iter().filter(|(_,c)| {
            !matches!(c.physical().shape(),Shape::Concat { row_ends,.. }
                if row_ends.binary_search(&(at-base)).is_ok())
        }).count();
        if !worth(smaller,runs) { return Ok(None) }

        let slots = Arc::make_mut(&mut f.slots);
        let fixed = matches!(group.plan.shape(),Shape::Struct { .. })
            && group.children.iter().all(|(_,c)| c.plan.refinement().is_none() && matches!(c.plan.shape(),Shape::Leaf(_)));
        if !fixed && matches!(group.plan.shape(),Shape::Struct { .. }) {
            let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
            for (_,col) in &mut group.children {
                if let Shape::Concat { row_ends,.. } = col.physical().shape()
                    && row_ends.binary_search(&(at-base)).is_ok() { continue }
                col.visit(self,&|_| true,at..at+1,&Some,slots,Arc::make_mut(&mut f.sources))?;
                if !col.divisible(at) { return Ok(None) }
            }
        }
        // A lazy evidence factory may allocate a fresh cell on every
        // visit. Give the two consumers one declaration before division.
        for m in f.sources.iter() {
            for d in &m.dependencies { slots.share(&d.0,&d.2); }
            if let Some((codes,values)) = &m.dict {
                let expr = match m.targets.first() {
                    Some(&id) => Self::entry_expr(self.query.conditions.get(id)),
                    None => self.output_expr(&m.dependencies[0].1),
                };
                if let Some(expr) = expr {
                    let shape = split::Node::Dict { codes: codes.dtype(), values: values.dtype(), entries: values.rows() };
                    let dtype = values.dtype().union_nullability(codes.dtype().nullability());
                    f.expressions.split(shape,&dtype,&expr,&|_| true)?;
                }
            }
        }
        let group = f.path.last().unwrap();
        for (_,col) in &group.children {
            col.share(slots,&r.rows,at);
        }
        slots.divide(&r.rows);
        if fixed { slots.fixed = Some(group.at.own); }
        Ok(Some(at))
    }
}

impl Placed<false> {
    fn ends(&self) -> Option<&[u64]> {
        match self.physical().shape() {
            Shape::Concat { row_ends,.. } => Some(row_ends),
            _ => None,
        }
    }

    fn physical(&self) -> &ColumnPlan {
        match self.plan.shape() {
            Shape::Dict { codes,.. } => codes,
            _ => &self.plan,
        }
    }

    fn share(&self, slots:&mut Slots, rows:&Range<u64>, at:u64) {
        if at <= self.at.rows.start || self.at.rows.end <= at { return }
        if let Shape::Leaf(leaf) = self.plan.shape() {
            slots.crossing(&self.at,rows);
            for need in leaf.inputs() {
                if let Need::Value(c) = need { slots.share(&self.at,c); }
            }
        }
        for (_,child) in &self.children { child.share(slots,rows,at); }
    }

    fn divisible(&self, at:u64) -> bool {
        if at <= self.at.rows.start || self.at.rows.end <= at { return true }
        match self.plan.shape() {
            Shape::Leaf(leaf) => leaf.codec().sliceable(),
            Shape::Concat { .. } | Shape::Dict { .. } => self.children.iter().all(|(_,c)| c.divisible(at)),
            _ => false,
        }
    }
}

impl Slots {
    fn share(&mut self, place:&Frame, cell:&Arc<dyn AnyCell>) {
        self.declare(place,cell);
        for need in cell.inputs() {
            if let Need::Value(c) = need { self.share(place,c); }
        }
    }
}

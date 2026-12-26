//! Price cuts against the remaining work. Place the declarations
//! both sides can use before committing rows to a decoder.
use super::*;
use crate::plan::{ColumnPlan,Cuts,Need};
use crate::policy::{BATCH_ROWS,MIN_BATCH_BYTES};
use crate::ledger::Kind;
use super::Book;
use scandal::kernel::cost::{FIELD_NS, GATHER_NS};
use crate::plan::AnyCell;
use rustc_hash::FxHashSet;

impl Lattice {
    // A group table costs a kernel batch cold. A slice pays a gather
    // and a decode. Charge setup once more, never credit it as row work.
    pub(super) fn worth_cut(&self, rates:&Book, rows:u64, cuts:u64, extra_rows:u64, handoff:u64,
                            parallel:Option<(&Facts,&Region,usize,u64)>) -> bool {
        let grouped = self.query.aggregate().is_some();
        let goal = if grouped { Goal::Reduce(0) } else { Goal::Emit(0) };
        let batch = BATCH_ROWS as f64;
        let cold = if grouped { FIELD_NS * batch } else { 0. };
        let width = if grouped { 1 } else { self.query.projected.max(1) };
        let measured = rates.recipe(goal,cold);
        let (mut setup,mut unit) = measured.unwrap_or((cold,FIELD_NS * width as f64));
        let Some((facts,r,idle,serial)) = parallel else { return unit*rows as f64 > cuts as f64*setup };
        let total = facts.rows.count(r.rows.clone());
        for c in self.query.conditions.iter().filter(|c| !c.is_advice()) {
            let pending = facts.rows.undecided(r.rows.clone(),c.id());
            if pending > 0 && let Some((fixed,rate)) = rates.recipe(Goal::Test(c.id()),0.) {
                setup += fixed;
                unit += rate * pending as f64 / total as f64;
            }
        }
        // Re-running a kernel in a crossing column costs a batch at
        // its share of the learned rate, with a cold floor for slicing.
        let slice = measured.map_or(GATHER_NS,|(_,rate)| (rate / width as f64).max(GATHER_NS));
        let price = cuts as f64 * (setup + handoff as f64 + slice*extra_rows as f64);
        // A shared whole decode saves no time on the overlapping rows.
        // Only the other columns and the disjoint pages can run in parallel.
        let work = unit * (total as f64 - serial as f64 / width as f64).max(0.);
        let gain = (unit * rows as f64 * idle as f64).min(work);
        // A split can create two further splits. Reserve CPU for them
        // before paying to slice a codec or make an extra group table.
        gain > price && (extra_rows == 0 && !grouped || price * 10. < work)
    }

    pub(super) fn proof_before_cut(&self, rates:&Book, f:&Facts, r:&Region, view:&dyn Standings) -> bool {
        // Zones that never settled a row have no return left to compare.
        f.sources.iter().any(|m| matches!(m.kind,Some(kind @ (Kind::TreeZones|Kind::ColumnZones))
            if m.targets.iter().any(|&id| {
                let c = self.query.conditions.get(id);
                let goal = if c.is_advice() { Goal::Advice(id) } else { Goal::Test(id) };
                let (at,field,..) = &*m.dependencies[0];
                rates.quote(goal,c.generation(),field,kind,at.own,false) != (0.,0.)
            })))
            && self.choose(rates,f,r.rows.clone(),None,&mut Missing::new(view)).0.kind.is_some()
    }

    // The normal cut has already tried the physical ends. Only separate
    // opens from their decodes for a pack we are about to read in full.
    pub(super) fn open_for_cut(&self, rates:&Book, r:&Region, f:&mut Facts, view:&dyn Standings,
                               under:&Rows) -> VortexResult<Option<Ask<Engine>>> {
        let Some(cost) = view.division_cost() else { return Ok(None) };
        let group = f.path.last().unwrap();
        if f.slots.cut_costs(group.at.own).is_some() || self.limit != u64::MAX || !self.query.conditions.is_empty() || !f.through.is_empty()
            || !f.inputs.is_empty() || under.count() < 2*self.batch.clamp(1,BATCH_ROWS)
            || f.slots.started_in(&r.rows)
            || !self.worth_cut(rates,under.count()/2,1,group.children.len() as u64*BATCH_ROWS,cost,Some((f,r,view.pressure(),0))) {
            return Ok(None)
        }
        let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
        let slots = Arc::make_mut(&mut f.slots);
        for (_,col) in &mut group.children {
            if !col.visit(self,&|_|true,r.rows.clone(),&|r| f.rows.next_row(r),slots,Arc::make_mut(&mut f.sources))? {
                return Ok(None)
            }
        }
        if !group.children.iter().any(|(_,c)| c.unknown(slots,&r.rows)) { return Ok(None) }
        let mut lay = slots.layout(self,r.rows.start)?;
        for (_,col) in &group.children {
            col.prepare(&mut lay,&mut f.pending,under,&|_|true,&|_|false,None)?;
        }
        Ok(lay.enter())
    }

    pub(super) fn divide(&self, rates:&Book, r: &Region, f: &mut Facts, view: &dyn Standings) -> VortexResult<Option<Ask<Engine>>> {
        if r.rows.end-r.rows.start < 2*self.batch.clamp(1,BATCH_ROWS) || self.limit != u64::MAX || self.query.expands() || f.end != r.rows.end
            || f.through.iter().any(|&end| end > r.rows.start)
            || !f.visible(r.rows.clone()) || self.query.columns.is_empty() {
            return Ok(None)
        }
        // Size an already covered projection before wiring the pack.
        // Unknown-width data needs at least its view. The legal cut and
        // crossing declarations below are identical to a parallel cut.
        let group = f.path.last().unwrap();
        let scalar = self.query.aggregate().is_some_and(Output::scalar);
        // Concat already offers whole children. Inside a group a scalar
        // result has no delivery window, so balance both sides of a steal.
        if scalar && !matches!(group.plan.shape(),Shape::Struct { .. }) { return Ok(None) }
        let wide = self.pack.is_some() && self.query.conditions.is_empty()
            && matches!(group.plan.shape(),Shape::Struct { .. })
            && {
                let width: usize = group.children.iter().map(|(_,col)|
                    col.plan.dtype().element_size().unwrap_or(16)).sum();
                f.rows.count(r.rows.clone()).saturating_mul(width as u64) > view.worker_bytes() as u64
            };
        let Some(cost) = view.division_cost().or(wide.then_some(0)) else { return Ok(None) };
        let idle = view.pressure();
        if (!wide && idle == 0) || self.query.conditions.iter().any(|c| c.is_advice() && !c.is_usable()) {
            return Ok(None)
        }
        if f.slots.started_in(&r.rows) { return Ok(None) }
        let n = f.rows.count(r.rows.clone());
        let grain = self.batch.clamp(1,BATCH_ROWS);
        if n < 2*grain { return Ok(None) }
        // Let a winning zone proof dispose of whole pieces before
        // cloning their evidence and committing to extra batches.
        if self.proof_before_cut(rates,f,r,view) { return Ok(None) }
        // The packed description takes the chunk itself. Bind all such
        // inputs in one wave, including dictionary pages, before committing
        // any row selection to a decode. Narrow packs use project directly.
        if wide && group.children.iter().any(|(_,c)| matches!(c.physical().shape(),Shape::Packed(_))) {
            let mut lay = Arc::make_mut(&mut f.slots).layout(self,r.rows.start)?;
            let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
            for (_,col) in &mut group.children {
                if !matches!(col.physical().shape(),Shape::Packed(_)) { continue }
                let page = if let Shape::Dict {values,..} = col.plan.shape() {
                    lay.cell(&col.at,values.entries().erase())?;
                    col.visit(self,&|_| true,r.rows.clone(),&Some,lay.slots,Arc::make_mut(&mut f.sources))?;
                    &col.children[0].1
                } else { &*col };
                let Shape::Packed(cell) = page.plan.shape() else { continue };
                let id = lay.discover(&page.at,cell.erase())?;
                let step = Candidate::new(Goal::Field(page.at.own),r.rows.clone());
                f.pending.entry(lay.slots.subscribe(id)).or_default().0.push(step);
            }
            if !f.pending.is_empty() { return Ok(lay.enter()) }
            return Ok(None)
        }
        let mid = f.rows.split_at(n/2,r.rows.clone());
        let base = group.at.rows.start;
        if f.slots.fixed == Some(group.at.own) {
            if !wide && !self.worth_cut(rates,n/2,1,group.children.len() as u64*BATCH_ROWS,cost,Some((f,r,idle,0))) { return Ok(None) }
            #[cfg(feature="counters")]
            crate::counters::division(!group.children.is_empty());
            return Ok(Some(Ask::Divide(mid)))
        }
        let nearest = |base:u64,ends:&[u64], eligible:&dyn Fn(u64)->bool| {
            let i = ends.partition_point(|&e| base+e < mid);
            let left = ends[..i].iter().rev().map(|e| base+e)
                .take_while(|&at| at > r.rows.start).find(|&at| eligible(at));
            let right = ends[i..].iter().map(|e| base+e)
                .take_while(|&at| at < r.rows.end).find(|&at| eligible(at));
            left.into_iter().chain(right).min_by_key(|at| at.abs_diff(mid))
        };
        // Only a covered, dense pack can commit a full crossing page
        // without learning anything else about which rows it needs.
        let predict = self.direct() && self.query.aggregate().is_none() && self.query.conditions.is_empty() && self.query.rows.is_none()
            && n == r.rows.end-r.rows.start;
        let at = match group.plan.shape() {
            Shape::Concat { row_ends,.. } => nearest(base,row_ends,&|_| true),
            Shape::Struct { .. } => {
                let guarded = !f.undecided(self,r.rows.clone()).is_empty();
                let projected = |i| self.query.columns[..self.query.projected].iter().any(|p| p.path[0].0 == i);
                let legal = |at| group.children.iter().all(|(i,c)| {
                    let plan = c.physical();
                    match plan.shape() {
                        Shape::Concat { row_ends,.. } if row_ends.binary_search(&(at-base)).is_ok() => true,
                        _ if guarded && projected(*i) => false,
                        Shape::Leaf(leaf) => {
                            let cuts = c.cuts(&f.slots,leaf);
                            cuts.allows(at-base) || matches!(cuts,Cuts::Whole | Cuts::Unknown)
                        },
                        Shape::Concat { .. } => true,
                        _ => false,
                    }
                });
                // Prefer a shared physical end even when a crossing leaf
                // is sliceable and has a closer boundary in a peer column.
                let common = group.children.iter().map(|(_,c)| c.ends()).min_by_key(|e| e.map(<[u64]>::len))
                    .flatten().and_then(|ends| {
                        // Far suffixes can use up the ordered output window
                        // while the head still has many chunks to process.
                        let aligned = |at| group.children.iter().all(|(_,c)|
                            c.ends().is_some_and(|e| e.binary_search(&(at-base)).is_ok()));
                        if scalar { return nearest(base,ends,&aligned) }
                        let target = f.rows.split_at(grain,r.rows.clone());
                        let i = ends.partition_point(|&e| base+e < target);
                        if let Some(first) = ends.get(i).map(|e| base+e)
                            && first <= mid && aligned(first) { return Some(first) }
                        nearest(base,ends,&aligned)
                    });
                if common.is_some() { common }
                else {
                    let first = f.rows.split_at(grain,r.rows.clone());
                    let last = f.rows.split_at(n-grain,r.rows.clone());
                    let ends = group.children.iter().filter_map(|(_,c)| c.ends())
                        .flat_map(|ends| {
                            let i = ends.partition_point(|&e| base+e < first);
                            ends[i..].iter().map(|e| base+e).take_while(|&at| at <= last)
                        });
                    // Aligned columns offer the same end. Legal cuts and
                    // their prices depend only on the row, not its source.
                    let mut seen = FxHashSet::default();
                    let best = ends.filter(|&at| seen.insert(at) && legal(at))
                        .min_by_key(|&at| (group.crossings(at),at.abs_diff(mid)));
                    if best.is_some() || guarded && group.children.iter().any(|(i,_)| projected(*i)) { best }
                    else {
                        // No physical end won. The leaves crossing the
                        // midpoint must agree on the same interior cut.
                        let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
                        let mut frames = Vec::new();
                        for (_,c) in &mut group.children {
                            if !matches!(c.plan.shape(),Shape::Leaf(_)) {
                                c.visit(self,&|_|true,mid..mid+1,&Some,Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                            }
                            let Some(page) = c.interior(mid) else { return Ok(None) };
                            let Shape::Leaf(leaf) = page.plan.shape() else { unreachable!() };
                            match f.slots.cuts(&page.at,leaf) {
                                Cuts::Anywhere | Cuts::Whole => {}
                                Cuts::Unknown if predict => {}
                                Cuts::At(ends) => frames.push((page.at.rows.clone(),ends)),
                                _ => return Ok(None),
                            }
                        }
                        match frames.first() {
                            None => Some(mid),
                            Some((rows,ends)) => nearest(rows.start,ends,&|at| first <= at && at <= last
                                && frames.iter().all(|(r,e)| r.contains(&at) && e.binary_search(&(at-r.start)).is_ok())),
                        }
                    }
                }
            }
            _ => None,
        };
        let Some(at) = at else { return Ok(None) };
        let group = f.path.last().unwrap();
        let smaller = f.rows.count(r.rows.start..at).min(f.rows.count(at..r.rows.end));
        if smaller < grain { return Ok(None) }
        let crossings = group.crossings(at);
        let mut serial = 0;
        let mut uncertain = 0;
        let mut overlap = 0;
        let mut extra = crossings as u64 * BATCH_ROWS;

        let slots = Arc::make_mut(&mut f.slots);
        let fixed = matches!(group.plan.shape(),Shape::Struct { .. })
            && group.children.iter().all(|(_,c)| c.plan.refinement().is_none() && matches!(c.plan.shape(),Shape::Leaf(leaf) if c.cuts(slots,leaf) == Cuts::Anywhere));
        if !fixed && matches!(group.plan.shape(),Shape::Struct { .. }) {
            let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
            for (_,col) in &mut group.children {
                if let Shape::Concat { row_ends,.. } = col.physical().shape()
                    && row_ends.binary_search(&(at-base)).is_ok() { continue }
                col.visit(self,&|_| true,at..at+1,&Some,slots,Arc::make_mut(&mut f.sources))?;
                let Some(page) = col.interior(at) else { return Ok(None) };
                let Shape::Leaf(leaf) = page.plan.shape() else { unreachable!() };
                let cuts = slots.cuts(&page.at,leaf);
                let range = &page.at.rows;
                if cuts == Cuts::Whole {
                    // Share one full decode plus two views, or repeat the
                    // page. Only the disjoint rows can earn a speedup.
                    serial += range.end.min(r.rows.end)-range.start.max(r.rows.start);
                    extra += page.plan.rows().min(2*BATCH_ROWS);
                    extra -= BATCH_ROWS;
                } else if cuts == Cuts::Unknown {
                    // Outside a dense projection the candidate came from
                    // a physical end. The guard or grouping key can share
                    // its full page, while disjoint peers run independently.
                    if !predict { continue }
                    uncertain += 1;
                    overlap += range.end.min(r.rows.end)-range.start.max(r.rows.start);
                } else if !cuts.allows(at-range.start) {
                    return Ok(None)
                }
            }
        }
        // When every crossing spans the entire piece, both packs
        // could stall behind the very same decode. Price that critical
        // path for a cold group. A shorter crossing is evidence of
        // independent chunks, retained when a child looks at fewer rows.
        let cold = f64::from(uncertain == crossings as u64 && overlap == uncertain*n);
        if uncertain > 0 {
            let group = f.path.last().unwrap();
            let history = slots.cut_costs(group.at.own);
            let whole = history.map_or(cold,|c| c.whole_fraction());
            let blocked = if history.is_none() && cold == 1. { n * group.children.len() as u64 } else { overlap };
            serial += (whole * blocked as f64) as u64;
            extra += (whole * (uncertain*BATCH_ROWS) as f64) as u64;
        }
        if wide && serial != 0 && serial >= n.saturating_mul(f.path.last().unwrap().children.len() as u64)
            || !wide && !self.worth_cut(rates,smaller,1,extra,cost,Some((f,r,idle,serial))) {
            return Ok(None)
        }
        let slots = Arc::make_mut(&mut f.slots);
        // A lazy evidence factory may allocate a fresh cell on every
        // visit. Give the two consumers one declaration before division.
        for m in f.sources.iter() {
            for d in &m.dependencies { slots.share(&d.0,&d.2); }
            if let Some((codes,values)) = &m.dict {
                let expr = match m.targets.first() {
                    Some(&id) => self.entry(id),
                    None => self.output_expr(&m.dependencies[0].1),
                };
                if let Some(expr) = expr {
                    self.dictionary_split(&mut f.expressions,codes.dtype(),values.dtype(),&expr)?;
                }
            }
        }
        let group = f.path.last().unwrap();
        if uncertain > 0 { slots.track(group.at.own,cold); }
        for (_,col) in &group.children {
            col.share(slots,&r.rows,at);
        }
        slots.divide(&r.rows);
        if fixed { slots.fixed = Some(group.at.own); }
        #[cfg(feature="counters")]
        crate::counters::division(crossings != 0);
        Ok(Some(Ask::Divide(at)))
    }
}

impl Placed {
    fn crossings(&self, at:u64) -> usize {
        self.children.iter().filter(|(_,c)| c.ends().is_none_or(|ends|
            ends.binary_search(&(at-self.at.rows.start)).is_err())).count()
    }

    // A run decode waits for its last page. Release a complete prefix
    // when its unpaid inputs fill a transfer batch. Ready work can hide
    // latency, but it cannot remove the transfer of the following pages.
    pub(super) fn shared_end(&self, start:u64, end:u64) -> Option<u64> {
        let base = self.at.rows.start;
        let ends = self.children.iter().map(|(_,c)| c.ends()).min_by_key(|e| e.map(<[u64]>::len))??;
        let i = ends.partition_point(|&e| base+e <= start);
        ends[i..].iter().map(|e| base+e).take_while(|&at| at < end)
            .find(|&at| self.crossings(at) == 0)
    }
}

impl Facts {
    pub(super) fn stream(&mut self, l:&Lattice, start:u64, view:&dyn Standings) -> VortexResult<()> {
        if !self.inputs.is_empty() || l.limit != u64::MAX { return Ok(()) }
        let Some(at) = self.path.last().unwrap().shared_end(start,self.end) else { return Ok(()) };
        let mut spans = vec![];
        let mut missing = Missing::new(view);
        let slots = Arc::make_mut(&mut self.slots);
        let group = Arc::make_mut(&mut self.path).last_mut().unwrap();
        // The filter is settled. Its columns still constrain the shared
        // end, but only projected pages with survivors can cost a read.
        let mut left = usize::MAX;
        for (i,c) in &mut group.children {
            if !l.query.conditions.is_empty() && !l.query.columns[..l.query.projected].iter()
                .any(|field| field.path[0].0 == *i) { continue }
            // An earlier offer may have placed pages that lost all rows.
            c.walk(l,&|_|true,start..at,&|r| self.rows.next_row(r),slots,Arc::make_mut(&mut self.sources),
                &mut left,&mut |page,slots,_| {
                    if !slots.opened(&page.at) { missing.inputs_at(slots,page,&mut spans); }
                })?;
        }
        if !spans.is_empty() {
            view.prepare(&spans);
            if view.cost(&spans) >= i128::from(view.flight_bytes().max(MIN_BATCH_BYTES as u64)) { self.end = at; }
        }
        Ok(())
    }
}

impl Placed<false> {
    pub(super) fn ends(&self) -> Option<&[u64]> {
        match self.physical().shape() {
            Shape::Concat { row_ends,.. } => Some(row_ends),
            _ => None,
        }
    }

    pub(super) fn physical(&self) -> &ColumnPlan {
        match self.plan.shape() {
            Shape::Dict { codes,.. } => self.children.first().map_or(codes,|(_,c)| &c.plan),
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

    fn cuts(&self, slots:&Slots, leaf:&crate::plan::Leaf) -> Cuts {
        if matches!(self.plan.shape(),Shape::Dict { .. }) {
            return self.children.first().map_or_else(|| leaf.cuts(None),|(_,c)| slots.cuts(&c.at,leaf))
        }
        slots.cuts(&self.at,leaf)
    }

    fn unknown(&self, slots:&Slots, rows:&Range<u64>) -> bool {
        if self.at.rows.start >= rows.end || self.at.rows.end <= rows.start { return false }
        match self.plan.shape() {
            Shape::Leaf(leaf) => !slots.opened(&self.at) && leaf.cuts(None) == Cuts::Unknown,
            Shape::Concat { .. } | Shape::Dict { .. } => self.children.iter().any(|(_,c)| c.unknown(slots,rows)),
            _ => false,
        }
    }

    fn interior(&self, at:u64) -> Option<&Self> {
        if !self.at.rows.contains(&at) { return None }
        match self.plan.shape() {
            Shape::Leaf(_) => Some(self),
            Shape::Concat { .. } | Shape::Dict { .. } => self.children.iter().find_map(|(_,c)| c.interior(at)),
            _ => None,
        }
    }
}

impl Slots {
    pub(super) fn share(&mut self, place:&Frame, cell:&Arc<dyn AnyCell>) {
        self.declare(place,cell);
        for need in cell.inputs() {
            if let Need::Value(c) = need { self.share(place,c); }
        }
    }
}

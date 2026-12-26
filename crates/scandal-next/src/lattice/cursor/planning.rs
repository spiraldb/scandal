//! A planning cursor installs facts only for a claimed stretch or the
//! neighbour sharing a test page. Delivery may slice the resulting array.
use super::*;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};
use vortex_array::{IntoArray,arrays::ChunkedArray};

pub(super) type Layout = Vec<(Range<u64>,OnceLock<Strip>)>;

impl Lattice {
    pub(super) fn stretches(&self,cols:&[Column],rows:u64,dense:bool) -> Layout {
        if dense {
            return cols[0].2.iter().map(|p| (p.rows.clone(),OnceLock::new())).collect()
        }
        // A limited scan claims a test page at a time. The output pages
        // need never be decoded just to make a prefix decision.
        if self.limit!=u64::MAX {
            let mut ends = self.query.conditions.iter().flat_map(|c| &c.input.columns)
                .flat_map(|&i| cols[i].2.iter().map(|p| p.rows.end)).collect::<Vec<_>>();
            ends.push(rows);
            ends.sort_unstable();
            ends.dedup();
            let mut start = 0;
            return ends.into_iter().map(|end| {
                let from = std::mem::replace(&mut start,end);
                (from..end,OnceLock::new())
            }).collect()
        }
        let step = cols.iter().flat_map(|c| c.2.iter()).map(|p| p.rows.end-p.rows.start).max().unwrap_or(rows).max(1);
        (0..rows).step_by(step as usize).map(|start|
            (start..start.saturating_add(step).min(rows),OnceLock::new())).collect()
    }

    pub(super) fn choose_test(&self, strip:&Decision, state:&(RowSet,Vec<ConditionId>,Vec<ConditionId>),
                              cols:&[Column], spare:bool, floor:u64) -> Option<usize> {
        let rates = self.ledger.rates.load();
        let rows = state.0.len() as f64;
        let price = |id| {
            let (mut fixed,mut unit) = rates.recipe(Goal::Test(id),0.).unwrap_or((0.,3.));
            for &col in &self.query.conditions.get(id).input.columns {
                let column = &cols[col];
                let missing = column.2[covering(column,&strip.rows)].iter().filter(|p| p.value.get().is_none()).count();
                if missing==0 { continue }
                let (setup,open) = rates.recipe(Goal::Open(column.0),0.)
                    .unwrap_or((3.*rows/missing as f64,0.));
                fixed += setup*missing as f64;
                unit += open;
            }
            (fixed,unit*rows)
        };
        let benefit = |id| {
            let (fixed,variable) = price(id);
            rates.filter(Goal::Test(id),0).1/(fixed+variable).max(f64::EPSILON)
        };
        let best = state.1.iter().enumerate().rev().max_by(|(_,a),(_,b)|
            benefit(**a).total_cmp(&benefit(**b)))?.0;
        if spare {
            let active = state.2[0];
            let (_,reject,empty) = rates.filter(Goal::Test(active),0);
            let (setup,work) = price(state.1[best]);
            let (start,running) = price(active);
            let waste = work*reject + setup*empty.unwrap_or(0.);
            if (setup+work-waste).min(start+running) <= waste + floor as f64 { return None }
        }
        Some(best)
    }

    pub(super) fn sample(&self,goal:Goal,n:u64,cut:u64,elapsed:u64) {
        self.ledger.rates.rcu(|old| {
            let mut rates = Book::clone(old);
            rates.filtered((goal,0),n,cut,elapsed);
            Arc::new(rates)
        });
    }
}

pub(super) fn overlaps(strips:&Layout, rows:&Range<u64>) -> Range<usize> {
    strips.partition_point(|s| s.0.end<=rows.start)..strips.partition_point(|s| s.0.start<rows.end)
}

pub(super) fn covering(column:&Column, rows:&Range<u64>) -> Range<usize> {
    page_at(column,rows.start)..page_at(column,rows.end-1)+1
}

pub(super) fn selected(column:&Column, span:&Range<u64>, rows:&RowSet) -> VortexResult<ArrayRef> {
    let mut parts = vec![];
    for i in covering(column,span) {
        let page = &column.2[i];
        let wanted = rows.intersect(&RowSet::from_range(page.rows.clone()));
        if wanted.is_empty() { continue }
        let (under,array) = page.value.get().unwrap().lock().as_ref().unwrap().clone();
        if wanted==under { parts.push(array); continue }
        let bounds = span.start.max(page.rows.start)..span.end.min(page.rows.end);
        let ranks = under.ranks();
        column.4[3].fetch_add(1,Relaxed);
        let part = array.slice(ranks.before(bounds.start) as usize..ranks.before(bounds.end) as usize)?;
        let local = under.intersect(&RowSet::from_range(bounds));
        parts.push(if wanted==local { part } else {
            column.4[4].fetch_add(1,Relaxed);
            part.filter(local.subset_positional_mask(&wanted))?
        });
    }
    if parts.len()==1 { return Ok(parts.pop().unwrap()) }
    column.4[5].fetch_add(1,Relaxed);
    Ok(ChunkedArray::try_new(parts,column.1.dtype().clone())?.into_array())
}

// Time from host poll to entering a take and elapsed work per unit.
// Minima discount preemption. The first take of a kind samples cold.
pub(super) fn unit(costs:&[AtomicU64;4],goal:Goal) -> Option<&AtomicU64> {
    match goal {
        Goal::Describe => Some(&costs[1]),
        Goal::Visible(0) => Some(&costs[2]),
        Goal::Visible(1) => Some(&costs[3]),
        _ => None,
    }
}

pub(super) fn floor(costs:&[AtomicU64;4]) -> u64 {
    costs[0].load(Relaxed).saturating_mul(10)
}

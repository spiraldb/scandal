//! A planning cursor installs facts only for a claimed stretch or the
//! neighbour sharing a test page. Delivery may slice the resulting array.
use super::*;
use vortex_array::{IntoArray,arrays::{ChunkedArray,Dict,DictArray,dict::DictArraySlotsExt}};

pub(super) type Layout = Vec<(Range<u64>,OnceLock<Strip>)>;

impl Lattice {
    /// From the ends of each column, or none of a column that takes any.
    pub(super) fn stretches(&self,ends:&[Option<Vec<u64>>],rows:u64) -> Vec<Range<u64>> {
        let mut stated = ends.iter().flatten();
        // When every column has the same cuts, a fixed stride would
        // split pages as soon as one of them differs in length.
        if let Some(first) = stated.next() && stated.all(|e|e==first) {
            let mut start = 0;
            return first.iter().map(|&end|std::mem::replace(&mut start,end)..end).filter(|r|!r.is_empty()).collect()
        }
        let step = self.query.conditions.iter().flat_map(|c| &c.input.columns)
            .filter_map(|&i| ends.get(i)?.as_ref()?.first().copied()).max()
            .or_else(|| ends.iter().flatten().flat_map(|e| std::iter::once(e[0]).chain(e.windows(2).map(|w|w[1]-w[0]))).max())
            .unwrap_or(rows).max(1);
        (0..rows).step_by(step as usize).map(|start| start..start.saturating_add(step).min(rows)).collect()
    }

    pub(super) fn choose_test(&self, strip:&Decision, state:&Facts,
                              cols:&[Column], near:impl Fn(&ConditionId)->bool) -> usize {
        let rates = self.rates.load();
        let rows = state.0.len() as f64;
        let price = |id| {
            let (mut fixed,mut unit) = rates.recipe(Goal::Test(id),0.).unwrap_or((0.,3.));
            for &col in &self.query.conditions.get(id).input.columns {
                let column = &cols[col];
                let missing = column.2[covering(column,&strip.rows)].iter().filter(|p| p.value.get().is_none()).count();
                if missing==0 { continue }
                let (setup,open) = rates.recipe(Goal::Open(column.0),0.)
                    .unwrap_or((column.1.dtype().element_size().unwrap_or(16) as f64*rows/missing as f64,0.));
                fixed += setup*missing as f64;
                unit += open;
            }
            (fixed,unit*rows)
        };
        let benefit = |id| {
            let (fixed,variable) = price(id);
            rates.filter(Goal::Test(id),0).1/(fixed+variable).max(f64::EPSILON)
        };
        // A test that can fail sees only what every test before it has kept.
        let legal = |id:ConditionId| {
            let earlier = self.query.conditions.get(id).must_follow();
            !state.1.iter().any(|other|earlier.contains(&other.0))
        };
        // Use what is here first. A cold exact hint would fetch the
        // projected keys before a required filter could spare them.
        // Its maps still compete with every other proof.
        let priority = |id:&ConditionId| (near(id),!self.query.conditions.get(*id).is_advice());
        state.1.iter().enumerate().rev().filter(|(_,id)|legal(**id)).max_by(|(_,a),(_,b)|
            priority(a).cmp(&priority(b)).then(benefit(**a).total_cmp(&benefit(**b)))).expect("pending test").0
    }

    pub(super) fn publish_samples(&self, samples:&mut Vec<(Goal,u64,u64,u64)>) {
        if samples.is_empty() { return }
        self.rates.rcu(|old| {
            let mut rates = Book::clone(old);
            for &(goal,n,cut,elapsed) in samples.iter() { rates.filtered((goal,0),n,cut,elapsed); }
            Arc::new(rates)
        });
        samples.clear();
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
        let (under,array) = {
            let value = page.value.get().unwrap().lock();
            let (rows,array,_) = value.as_ref().unwrap();
            (rows.clone(),array.clone())
        };
        if wanted==under { parts.push(array); continue }
        let bounds = span.start.max(page.rows.start)..span.end.min(page.rows.end);
        let ranks = under.ranks();
        device::records::add(&column.3,3,1);
        // Keep the dictionary visible to consumers of a row piece.
        // A slice around it would make them gather every entry first.
        let dict = array.as_opt::<Dict>();
        let codes = dict.as_ref().map_or(&array, |d| d.codes());
        let part = codes.slice(ranks.before(bounds.start) as usize..ranks.before(bounds.end) as usize)?;
        let local = under.intersect(&RowSet::from_range(bounds));
        let part = if wanted==local { part } else {
            device::records::add(&column.3,4,1);
            part.filter(local.subset_positional_mask(&wanted))?
        };
        parts.push(match dict {
            Some(d) => DictArray::try_new(part,d.values().clone())?.into_array(),
            None => part,
        });
    }
    if parts.len()==1 { return Ok(parts.pop().unwrap()) }
    device::records::add(&column.3,5,1);
    Ok(ChunkedArray::try_new(parts,column.1.dtype().clone())?.into_array())
}

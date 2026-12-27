//! A planning cursor installs facts only for a claimed stretch or the
//! neighbour sharing a test page. Delivery may slice the resulting array.
use super::*;
use vortex_array::{
    IntoArray,
    arrays::{ChunkedArray, Dict, DictArray, dict::DictArraySlotsExt},
};

pub(super) type Layout = Vec<(Range<u64>, OnceLock<Strip>)>;

impl Program {
    /// The pages of whichever column has the fewest, a tested one if any is.
    pub(super) fn stretches(&self, ends: &[Option<Vec<u64>>], rows: u64) -> Vec<Range<u64>> {
        let fewest = |cols: &mut dyn Iterator<Item = usize>| {
            cols.filter_map(|i| ends.get(i)?.as_ref())
                .min_by_key(|e| e.len())
        };
        let own = fewest(
            &mut self
                .query
                .conditions
                .iter()
                .flat_map(|c| c.input.columns.iter().copied()),
        )
        .or_else(|| fewest(&mut (0..ends.len())));
        let mut start = 0;
        own.map_or(&[rows][..], |e| e)
            .iter()
            .map(|&end| std::mem::replace(&mut start, end)..end)
            .filter(|r| !r.is_empty())
            .collect()
    }

    /// The most rows rejected for the time it takes, reading and opening what is missing included.
    /// What has not been measured yet counts nothing, so that it soon is.
    pub(super) fn choose_test(
        &self,
        strip: &Decision,
        state: &Facts,
        cols: &[Column],
        near: impl Fn(&ConditionId) -> bool,
        read: impl Fn(usize, usize) -> f64,
    ) -> usize {
        if state.1.len() == 1 {
            return 0;
        }
        let rates = self.rates.load();
        let rows = state.0.len() as f64;
        let price = |id| {
            let (mut fixed, mut unit) = rates.recipe(Goal::Test(id)).unwrap_or_default();
            for &col in &self.query.conditions.get(id).input.columns {
                let column = &cols[col];
                let missing =
                    covering(column, &strip.rows).filter(|&j| column.2[j].get().is_none());
                let (setup, open) = rates.recipe(Goal::Open(column.0)).unwrap_or_default();
                let mut opens = false;
                for j in missing {
                    fixed += setup + read(col, j);
                    opens = true;
                }
                if opens {
                    unit += open;
                }
            }
            fixed + unit * rows
        };
        // The first cut gives up dense input. Unless it empties the
        // stretch, the remaining pages still have to be opened and tested.
        let dense = state.0.len() == strip.rows.end - strip.rows.start;
        let total = if dense {
            state.1.iter().copied().map(price).sum::<f64>()
        } else {
            0.
        };
        let benefit = |id| {
            let (_, cut, empty) = rates.filter(Goal::Test(id), 0);
            let own = price(id);
            let rest = (total - own).max(0.) * (1. - empty.unwrap_or_default());
            cut / (own + rest).max(f64::EPSILON)
        };
        // A test that can fail sees only what every test before it has kept.
        let legal = |id: ConditionId| {
            let earlier = self.query.conditions.get(id).must_follow();
            !state.1.iter().any(|other| earlier.contains(&other.0))
        };
        // Use what is here first. A cold exact hint would fetch the
        // projected keys before a required filter could spare them.
        // Its maps still compete with every other proof.
        let priority = |id: &ConditionId| (near(id), !self.query.conditions.get(*id).is_advice());
        state
            .1
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, id)| legal(**id))
            .max_by(|(_, a), (_, b)| {
                priority(a)
                    .cmp(&priority(b))
                    .then(benefit(**a).total_cmp(&benefit(**b)))
            })
            .expect("pending test")
            .0
    }

    pub(super) fn publish_samples(&self, samples: &mut Vec<(Goal, u64, u64, u64)>) {
        if samples.is_empty() {
            return;
        }
        self.rates.rcu(|old| {
            let mut rates = Book::clone(old);
            for &(goal, n, cut, elapsed) in samples.iter() {
                rates.filtered((goal, 0), n, cut, elapsed);
            }
            Arc::new(rates)
        });
        samples.clear();
    }
}

pub(super) fn overlaps<'a>(
    strips: &'a Layout,
    rows: &Range<u64>,
) -> impl Iterator<Item = usize> + 'a {
    intersections(strips, rows, |s| &s.0)
}

pub(super) fn covering<'a>(
    column: &'a Column,
    rows: &Range<u64>,
) -> impl Iterator<Item = usize> + 'a {
    intersections(&column.2, rows, |p| &p.rows)
}

pub(super) fn selected(
    column: &Column,
    span: &Range<u64>,
    rows: &RowSet,
) -> VortexResult<ArrayRef> {
    select(column, span, rows, |_| {})
}

pub(super) fn select(
    column: &Column,
    span: &Range<u64>,
    rows: &RowSet,
    mut keep: impl FnMut(&[scheduler::Backing]),
) -> VortexResult<ArrayRef> {
    let mut parts = vec![];
    for i in covering(column, span) {
        let page = &column.2[i];
        let wanted = rows.intersect(&RowSet::from_range(page.rows.clone()));
        if wanted.is_empty() {
            continue;
        }
        let (under, array) = {
            let value = page.get().unwrap().lock();
            let (rows, array, _, held) = value.as_ref().unwrap();
            keep(held);
            (rows.clone(), array.clone())
        };
        if wanted == under {
            parts.push(array);
            continue;
        }
        let bounds = span.start.max(page.rows.start)..span.end.min(page.rows.end);
        let ranks = under.ranks();
        scheduler::records::add(&column.3, 3, 1);
        // Keep the dictionary visible to consumers of a row piece.
        // A slice around it would make them gather every entry first.
        let dict = array.as_opt::<Dict>();
        let codes = dict.as_ref().map_or(&array, |d| d.codes());
        let part =
            codes.slice(ranks.before(bounds.start) as usize..ranks.before(bounds.end) as usize)?;
        let local = under.intersect(&RowSet::from_range(bounds));
        let part = if wanted == local {
            part
        } else {
            scheduler::records::add(&column.3, 4, 1);
            part.filter(local.subset_positional_mask(&wanted))?
        };
        parts.push(match dict {
            Some(d) => DictArray::try_new(part, d.values().clone())?.into_array(),
            None => part,
        });
    }
    if parts.len() == 1 {
        return Ok(parts.pop().unwrap());
    }
    scheduler::records::add(&column.3, 5, 1);
    let dtype = parts
        .first()
        .map_or(column.1.dtype(), |a| a.dtype())
        .clone();
    Ok(ChunkedArray::try_new(parts, dtype)?.into_array())
}

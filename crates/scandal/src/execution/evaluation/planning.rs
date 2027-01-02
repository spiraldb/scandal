//! A planning cursor installs facts only for a claimed stretch or the
//! neighbour sharing a test page.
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

    pub(super) fn publish_samples(&self, samples: &mut Vec<Sample>) {
        for ((goal, version), n, cut, full, units, elapsed) in samples.drain(..) {
            self.rates[&Work(goal)].sample(version, n, cut, full, units, elapsed);
        }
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
    select(column, span, rows, |_, _, _| {})
}

/// The given rows. A dictionary stays visible to the consumer.
pub(super) fn select<'a>(
    column: &'a Column,
    span: &Range<u64>,
    rows: &RowSet,
    mut keep: impl FnMut(
        &[scheduler::Backing],
        Option<&'a Decoded>,
        Option<&scandal_vortex_kernels::histogram::Counts>,
    ),
) -> VortexResult<ArrayRef> {
    let mut parts = vec![];
    for i in covering(column, span) {
        let page = &column.2[i];
        let wanted = rows.intersect(&RowSet::from_range(page.rows.clone()));
        if wanted.is_empty() {
            continue;
        }
        let bounds = span.start.max(page.rows.start)..span.end.min(page.rows.end);
        let slot = page.get().unwrap();
        let (under, array, take) = {
            let mut value = slot.lock();
            let PageData {
                rows: under,
                array,
                held,
                ranks,
                histogram,
                ..
            } = value.as_mut().unwrap();
            if wanted == *under {
                let shared = column.2.len() > 1 && matches!(column.1.shape(), Shape::Dict { .. });
                // A page histogram describes the whole reduction only when
                // it supplies every requested row by itself.
                keep(
                    held,
                    shared.then_some(slot),
                    histogram.as_ref().filter(|_| under == rows),
                );
                parts.push(array.clone());
                continue;
            }
            keep(held, Some(slot), None);
            let ranks = ranks.get_or_insert_with(|| Box::new(under.ranks()));
            let take = ranks.before(bounds.start) as usize..ranks.before(bounds.end) as usize;
            (under.clone(), array.clone(), take)
        };
        scheduler::records::add(&column.3, 3, 1);
        // Keep the dictionary visible to consumers of a row piece.
        // A slice around it would make them gather every entry first.
        let dict = array.as_opt::<Dict>();
        let codes = dict.as_ref().map_or(&array, |d| d.codes());
        let part = codes.slice(take)?;
        // Every wanted row is present. A matching count proves this
        // slice already contains just those rows, even for a sparse page.
        let part = if part.len() as u64 == wanted.len() {
            part
        } else {
            let local = under.intersect(&RowSet::from_range(bounds));
            scheduler::records::add(&column.3, 4, 1);
            part.filter(local.subset_positional_mask(&wanted))?
        };
        let part = match dict {
            Some(d) => DictArray::try_new(part, d.values().clone())?.into_array(),
            None => part,
        };
        parts.push(part);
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

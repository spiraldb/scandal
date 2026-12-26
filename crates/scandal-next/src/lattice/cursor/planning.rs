//! A planning prefix advances in whole page widths. Only delivery is
//! capped by batch size. A staggered page can belong to adjacent prefixes.
use super::*;
use std::ops::Index;
use vortex_array::{IntoArray,arrays::ChunkedArray};

pub(super) struct Planning {
    step: u64,
    rows: u64,
    groups: Vec<Range<u64>>,
    slots: Vec<OnceLock<Strip>>,
    projected: usize,
}

impl Planning {
    pub fn new(columns:&[Column], projected:usize, dense:bool) -> Self {
        let rows = columns[0].2.last().unwrap().rows.end;
        let step = columns.iter().flat_map(|c| &c.2)
            .map(|p| p.rows.end-p.rows.start).max().unwrap();
        let groups = if dense {
            let groups:Vec<_> = columns[0].2.iter().map(|p| p.rows.clone()).collect();
            assert!(columns.iter().all(|col| col.2.iter().map(|p| &p.rows).eq(&groups)));
            groups
        } else { vec![] };
        let count = if dense { groups.len() } else { rows.div_ceil(step) as usize };
        Self { step,rows,groups,slots:(0..count).map(|_| OnceLock::new()).collect(),projected }
    }

    pub fn len(&self) -> usize { self.slots.len() }

    pub fn users(&self, rows:&Range<u64>) -> Range<usize> {
        (rows.start/self.step) as usize..rows.end.div_ceil(self.step) as usize
    }

    pub fn selection(&self, page:&Page) -> RowSet {
        RowSet::union_all(self.users(&page.rows).map(|i| {
            self[i].1.lock().0.intersect(&RowSet::from_range(page.rows.clone()))
        }))
    }
}

impl Index<usize> for Planning {
    type Output = Strip;
    fn index(&self,i:usize) -> &Strip {
        self.slots[i].get_or_init(|| {
            let rows = self.groups.get(i).cloned().unwrap_or_else(|| {
                let start = i as u64*self.step;
                start..start.saturating_add(self.step).min(self.rows)
            });
            let strip = Stretch::new(rows.clone(),self.projected);
            for col in 0..self.projected { assert!(!strip.installed(col)) }
            let width = if self.groups.is_empty() { rows.end-rows.start } else { 1 };
            (strip,Mutex::new((RowSet::from_range(rows),vec![],vec![])),
             Slot::new(0..width*self.projected as u64))
        })
    }
}

pub(super) fn pages(column:&Column, rows:&Range<u64>) -> Range<usize> {
    page_at(column,rows.start)..page_at(column,rows.end-1)+1
}

pub(super) fn selected(column:&Column, span:&Range<u64>, rows:&RowSet) -> ArrayRef {
    let mut parts = vec![];
    for i in pages(column,span) {
        let page = &column.2[i];
        let wanted = rows.intersect(&RowSet::from_range(page.rows.clone()));
        if wanted.is_empty() { continue }
        let (under,data) = page.value.get().unwrap();
        let array = data.lock().as_ref().unwrap().0.clone();
        if &wanted==under { parts.push(array); continue }
        let bounds = span.start.max(page.rows.start)..span.end.min(page.rows.end);
        let ranks = under.ranks();
        let part = array.slice(ranks.before(bounds.start) as usize..ranks.before(bounds.end) as usize).unwrap();
        let local = under.intersect(&RowSet::from_range(bounds));
        parts.push(if wanted==local { part } else {
            part.filter(local.subset_positional_mask(&wanted)).unwrap()
        });
    }
    if parts.len()==1 { return parts.pop().unwrap() }
    ChunkedArray::try_new(parts,column.1.dtype().clone()).unwrap().into_array()
}

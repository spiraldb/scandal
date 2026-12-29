//! One visit order for the planning walk. Keep physical indices for slots,
//! proofs, addresses and delivery. Only window distances follow the walk.
use super::*;
use crate::execution::{VisitKey, rank};
use smallvec::SmallVec;

pub(super) struct Visit {
    pub at: u64,
    pub next: Option<(usize, usize)>,
    pub end: usize,
}

// A prefix suffices for a visit preference. Unknown trailing fields
// widen the interval, so a later key cannot jump an unknown earlier one.
type Key = SmallVec<[u128; 2]>;
type Bounds = (Key, Key);

pub(in super::super) fn tuple(
    program: &Program,
    mut field: impl FnMut(usize, &VisitKey) -> Option<(u128, u128)>,
) -> Option<Bounds> {
    let mut lo = Key::new();
    let mut hi = Key::new();
    for (i, k) in program.order.iter().enumerate() {
        let (a, b) = match field(i, k) {
            Some(range) => range,
            None if i == 0 => return None,
            None => (0, u128::MAX),
        };
        lo.push(a);
        hi.push(b);
    }
    Some((lo, hi))
}

pub(in super::super) fn bounds(
    program: &Program,
    table: &ZoneTable,
    rows: Range<u64>,
    key: &VisitKey,
) -> Option<(u128, u128)> {
    if rows.is_empty() {
        return None;
    }
    let ends = table.row_ends();
    let mut ctx = program.ctx.clone();
    let first = ends.partition_point(|&e| e <= rows.start);
    let last = ends.partition_point(|&e| e < rows.end);
    let (mut low, mut high) = (u128::MAX, 0);
    if first > last || last >= ends.len() {
        return None;
    }
    let null = if key.nulls_first { 0 } else { u128::MAX };
    for i in first..=last {
        let zone = table.claim(i, &mut ctx).ok()?;
        if zone.null_count.is_some_and(|n| n > 0) {
            low = low.min(null);
            high = high.max(null);
            if zone.null_count == Some(ends[i] - if i == 0 { 0 } else { ends[i - 1] }) {
                continue;
            }
        }
        let a = rank::encode(&zone.min?)?;
        let b = rank::encode(&zone.upper?.0)?;
        let (a, b) = if key.descending { (!b, !a) } else { (a, b) };
        low = low.min(1 + u128::from(a));
        high = high.max(1 + u128::from(b));
    }
    Some((low, high))
}

/// Even overlapping zones can distinguish a short ranking. When there
/// are more known extremes than places, try the most promising ones first.
pub(in super::super) fn sort<T>(program: &Program, runs: &mut [(Option<Bounds>, T)]) {
    let places = program.query.top.as_ref().map_or(u64::MAX, |top| top.k());
    for known in runs.split_mut(|r| r.0.is_none()) {
        let Some(best_end) = known.iter().map(|r| &r.0.as_ref().unwrap().1).min() else {
            continue;
        };
        if known.len() as u64 > places || known.iter().any(|r| &r.0.as_ref().unwrap().0 > best_end)
        {
            known.sort_by(|a, b| a.0.as_ref().unwrap().0.cmp(&b.0.as_ref().unwrap().0));
        }
    }
}

impl Scheduler {
    pub(in super::super) fn first(&self, k: usize) -> (usize, usize) {
        if !self.heap() {
            return (k, 0);
        }
        // Never wait for a footer to improve the choice. Only the planning
        // turn can reach these files, and none of their slots has a user yet.
        let files: Vec<_> = self.active[k..]
            .iter()
            .map_while(|a| a.load_full())
            .collect();
        let mut runs = vec![];
        for file in &files {
            let tables = &file.tables.lock().bounds;
            if tables.by_range.is_empty() {
                runs.push((None, (file.g, 0..file.strips.len())));
                continue;
            }
            let mut start = 0;
            for (i, (span, _)) in file.strips.iter().enumerate() {
                // A page starts with its first buyer. Keep all its users
                // together, including transitive overlaps in other columns.
                if file
                    .cols
                    .iter()
                    .any(|c| c.2[page_at(c, span.end - 1)].rows.end > span.end)
                {
                    continue;
                }
                let rows = file.strips[start].0.start..span.end;
                let key = tuple(&self.program, |_, k| {
                    file.maps(start)
                        .flat_map(|m| tables.at(&m.range))
                        .filter(|(r, _)| r.start <= rows.start && rows.end <= r.end)
                        .flat_map(|(r, t)| t.iter().map(move |p| (r.start, p)))
                        .filter(|(_, p)| p.0 == k.col)
                        .filter_map(|(base, (_, t, _))| {
                            bounds(&self.program, t, rows.start - base..rows.end - base, k)
                        })
                        .reduce(|a, b| (a.0.max(b.0), a.1.min(b.1)))
                });
                runs.push((key, (file.g, start..i + 1)));
                start = i + 1;
            }
        }
        sort(&self.program, &mut runs);
        if runs
            .iter()
            .map(|(_, (g, range))| (*g, range.start))
            .is_sorted()
        {
            return (k, 0);
        }
        // Transfer disjoint physical intervals before permuting their visits.
        for file in &files {
            for i in 0..file.strips.len() {
                file.claim(self, i);
            }
        }
        let end = k + files.len();
        let mut order: Vec<Vec<_>> = files
            .iter()
            .map(|file| {
                file.strips
                    .iter()
                    .map(|_| Visit {
                        at: 0,
                        next: None,
                        end,
                    })
                    .collect()
            })
            .collect();
        let mut walk = runs
            .into_iter()
            .flat_map(|(_, (g, range))| range.map(move |i| (g, i)))
            .peekable();
        let first = *walk.peek().unwrap();
        let mut at = self.groups[k].2;
        while let Some((g, i)) = walk.next() {
            order[g - k][i] = Visit {
                at,
                next: walk.peek().copied(),
                end,
            };
            let file = &files[g - k];
            let span = &file.strips[i].0;
            at += span.end - span.start;
            if i + 1 == file.strips.len() {
                at += file.end - file.base - file.rows
            }
        }
        for (file, path) in files.iter().zip(order) {
            assert!(file.visits.set(path).is_ok())
        }
        first
    }
}

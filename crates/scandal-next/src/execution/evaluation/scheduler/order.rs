//! One visit order for the planning walk. Keep physical indices for slots,
//! proofs, addresses and delivery. Only window distances follow the walk.
use super::*;
use crate::execution::rank;

pub(super) struct Visit {
    pub at: u64,
    pub next: Option<(usize, usize)>,
    pub end: usize,
}

type Bounds = (u64, u64);

pub(in super::super) fn bounds(
    program: &Program,
    table: &ZoneTable,
    rows: Range<u64>,
    descending: bool,
) -> Option<Bounds> {
    let ends = table.row_ends();
    let mut ctx = program.ctx.clone();
    let first = ends.partition_point(|&e| e <= rows.start);
    let last = ends.partition_point(|&e| e < rows.end);
    let (mut low, mut high) = (u64::MAX, 0);
    if first > last || last >= ends.len() {
        return None;
    }
    for i in first..=last {
        let zone = table.claim(i, &mut ctx).ok()?;
        low = low.min(rank::encode(&zone.min?)?);
        high = high.max(rank::encode(&zone.upper?.0)?);
    }
    Some(if descending {
        (!high, !low)
    } else {
        (low, high)
    })
}

/// Missing evidence is no reason to move. Where every interval has a
/// common point, choosing by an extreme alone can only be a guess.
pub(in super::super) fn sort<T>(runs: &mut [(Option<Bounds>, T)]) {
    for known in runs.split_mut(|r| r.0.is_none()) {
        let Some(best_end) = known.iter().map(|r| r.0.unwrap().1).min() else {
            continue;
        };
        if known.iter().any(|r| r.0.unwrap().0 > best_end) {
            known.sort_by_key(|r| r.0.unwrap().0);
        }
    }
}

impl Scheduler {
    pub(in super::super) fn first(&self, k: usize) -> (usize, usize) {
        if !self.heap() {
            return (k, 0);
        }
        let (path, desc) = self.program.order.as_ref().unwrap();
        let Some(col) = self
            .program
            .query
            .columns
            .iter()
            .position(|c| c.path == *path)
        else {
            return (k, 0);
        };
        // Never wait for a footer to improve the choice. Only the planning
        // turn can reach these files, and none of their slots has a user yet.
        let files: Vec<_> = self.active[k..]
            .iter()
            .map_while(|a| a.load_full())
            .collect();
        let mut runs = vec![];
        for file in &files {
            let tables = &file.tables.lock().bounds;
            if tables.is_empty() {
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
                let key = tables
                    .iter()
                    .filter(|(r, _)| r.start <= rows.start && rows.end <= r.end)
                    .flat_map(|(r, t)| t.iter().map(move |p| (r.start, p)))
                    .filter(|(_, p)| p.0 == col)
                    .filter_map(|(base, (_, t))| {
                        bounds(&self.program, t, rows.start - base..rows.end - base, *desc)
                    })
                    .reduce(|a, b| (a.0.max(b.0), a.1.min(b.1)));
                runs.push((key, (file.g, start..i + 1)));
                start = i + 1;
            }
        }
        sort(&mut runs);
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

use super::{Error, Kind, List, Mask, Policy, Recipe, Resolved, RowSet};

/// Each run ends at (physical, packed). Rank is constant in every hole.
struct Ranks {
    ends: Vec<(u64, u64)>,
    next: usize,
}

impl Ranks {
    fn new(rows: &RowSet) -> Self {
        let mut count = 0;
        let mut ends = Vec::new();
        rows.visit_runs(|r| {
            count += r.end - r.start;
            ends.push((r.end, count));
        });
        Self { ends, next: 0 }
    }

    fn before(&mut self, x: u64) -> u64 {
        // Contiguous lists ask for the same boundary twice. Walk forward
        // through surviving runs. After a backwards seek (overlapping or
        // unordered views), find the new position by binary search.
        if self.next > 0 && self.ends[self.next - 1].0 > x {
            self.next = self.ends[..self.next].partition_point(|&(end, _)| end <= x);
        } else if self.next < self.ends.len() && self.ends[self.next].0 <= x {
            self.next += 1;
            // Bound the cost of a long jump even for alternating views.
            if self.next < self.ends.len() && self.ends[self.next].0 <= x {
                self.next += self.ends[self.next..].partition_point(|&(end, _)| end <= x);
            }
        }
        let i = self.next;
        let prior = if i == 0 { 0 } else { self.ends[i - 1].1 };
        self.ends.get(i).map_or(prior, |&(end, rank)| {
            prior.max(rank.saturating_sub(end - x))
        })
    }

    // Physical exclusive end just after the nth survivor, n > 0.
    fn through(&self, n: u64) -> u64 {
        let (end, rank) = self.ends[self.ends.partition_point(|&(_, rank)| rank < n)];
        end - (rank - n)
    }
}

impl<'a, T: Copy + TryInto<u64>> Resolved<'a, T> {
    pub(super) fn from_lists(lists: Vec<List>) -> Self {
        let rows = RowSet::from_ranges(lists.iter().map(List::elements));
        Self {
            rows,
            recipe: Recipe::Lists(lists),
            filtered: false,
        }
    }

    /// Keep the mapping after its decoded inputs have been released.
    pub fn into_owned(self) -> Resolved<'static, T> {
        let recipe = match self.recipe {
            Recipe::Lists(lists) => Recipe::Lists(lists),
            Recipe::Dense { .. } => Recipe::Lists(self.spans().collect()),
        };
        Resolved {
            rows: self.rows,
            recipe,
            filtered: self.filtered,
        }
    }

    /// Distinct physical demand. A page is shared iff both halves meet it.
    pub fn rows(&self) -> &RowSet {
        &self.rows
    }

    /// Borrow original boundaries with a base for contiguous, unfiltered lists.
    pub fn offsets(&self) -> Option<&'a [T]> {
        match &self.recipe {
            Recipe::Dense { offsets, .. } if !self.filtered => Some(offsets),
            _ => None,
        }
    }

    /// Selected parents and their physical element ranges, before filtering.
    pub fn spans(&self) -> impl Iterator<Item = List> + '_ {
        let (first, offsets, valid, lists) = match &self.recipe {
            Recipe::Dense {
                first,
                offsets,
                valid,
            } => (*first, *offsets, *valid, &[][..]),
            Recipe::Lists(v) => (0, &[][..], None, v.as_slice()),
        };
        offsets
            .windows(2)
            .enumerate()
            .map(move |(i, w)| {
                // Already checked by Mapping::build.
                let start = w[0]
                    .try_into()
                    .unwrap_or_else(|_| unreachable!("boundary checked when resolving the list"));
                let end = w[1]
                    .try_into()
                    .unwrap_or_else(|_| unreachable!("boundary checked when resolving the list"));
                let kind = if valid.is_some_and(|v| !v[i]) {
                    Kind::Null
                } else if start == end {
                    Kind::Empty
                } else {
                    Kind::Elements
                };
                List {
                    parent: first + i as u64,
                    kind,
                    elements: start..end,
                }
            })
            .chain(lists.iter().cloned())
    }

    /// Ranges into rows() in parent order. Repeated views repeat their ranges.
    pub fn lists(&self) -> impl Iterator<Item = List> + '_ {
        let mut ranks = Ranks::new(&self.rows);
        self.spans().map(move |mut list| {
            let r = list.elements;
            list.elements = ranks.before(r.start)..ranks.before(r.end);
            list
        })
    }

    // Unfiltered lengths need no ranks, even for unordered views.
    fn lengths(&self) -> impl Iterator<Item = u64> + '_ {
        let mut ranks = self.filtered.then(|| Ranks::new(&self.rows));
        self.spans().map(move |list| {
            let r = list.elements;
            match &mut ranks {
                Some(index) => {
                    let start = index.before(r.start);
                    index.before(r.end) - start
                }
                None => r.end - r.start,
            }
        })
    }

    /// New offsets after gathering lists() in order, including null and empty parents.
    pub fn new_offsets(&self) -> Result<Vec<u64>, Error> {
        let mut offsets = vec![0];
        let mut n = 0u64;
        for len in self.lengths() {
            n = n.checked_add(len).ok_or(Error::CountOverflow)?;
            offsets.push(n);
        }
        Ok(offsets)
    }

    pub fn unnest_count(&self, policy: Policy, synthetic_passes: bool) -> Result<u64, Error> {
        self.lists().try_fold(0u64, |total, list| {
            total
                .checked_add(list.unnest_count(policy, synthetic_passes))
                .ok_or(Error::CountOverflow)
        })
    }

    /// Stream (original parent, packed child index). None denotes a synthetic
    /// null. Take a prefix of this iterator for LIMIT including synthetic rows.
    pub fn unnest(
        &self,
        policy: Policy,
        synthetic_passes: bool,
    ) -> impl Iterator<Item = (u64, Option<u64>)> + '_ {
        self.lists().flat_map(move |list| {
            (0..list.unnest_count(policy, synthetic_passes))
                .map(move |i| (list.parent, list.index(i)))
        })
    }

    fn with_rows(mut self, rows: RowSet) -> Self {
        self.filtered |= rows.len() < self.rows.len();
        self.rows = rows;
        self
    }

    /// Mask on the distinct packed child.
    pub fn filter(self, mask: &Mask) -> Result<Self, Error> {
        let rows = self
            .rows
            .try_intersect_by_rank(mask)
            .map_err(|_| Error::Shape)?;
        Ok(self.with_rows(rows))
    }

    /// Survivors in physical child coordinates.
    pub fn retain(self, survivors: &RowSet) -> Self {
        let rows = self.rows.intersect(survivors);
        self.with_rows(rows)
    }

    fn subset(&self, lists: Vec<List>) -> Self {
        let part = Self::from_lists(lists);
        if self.filtered {
            part.retain(&self.rows)
        } else {
            part
        }
    }

    /// LIMIT counts real occurrences, in parent order. Stop even inside a view.
    pub fn first(&self, n: u64) -> Self {
        self.prefix(n, Policy::Drop, false)
    }

    /// Null ancestors hide the physical range, including nonempty ranges.
    pub fn mask_parents(&self, hidden: &RowSet) -> Self {
        self.subset(
            self.spans()
                .map(|mut list| {
                    if hidden.contains(list.parent) {
                        list.kind = Kind::Null;
                        list.elements.end = list.elements.start;
                    }
                    list
                })
                .collect(),
        )
    }

    /// Count synthetic rows against the same occurrence limit as real rows.
    pub fn prefix(&self, mut n: u64, policy: Policy, synthetic_passes: bool) -> Self {
        let mut ranks = (self.filtered && n > 0).then(|| Ranks::new(&self.rows));
        let mut lists = Vec::new();
        for mut list in self.spans() {
            if n == 0 {
                break;
            }
            let mut rank = |x| ranks.as_mut().map_or(x, |r| r.before(x));
            let start = rank(list.elements.start);
            let len = if list.kind == Kind::Elements {
                rank(list.elements.end) - start
            } else {
                list.unnest_count(policy, synthetic_passes)
            };
            if len > n {
                list.elements.end = ranks.as_ref().map_or(start + n, |r| r.through(start + n));
            }
            n = n.saturating_sub(len);
            lists.push(list);
        }
        self.subset(lists)
    }

    /// Split at a physical parent boundary. Child positions stay absolute,
    /// so both halves can use the same page opening, even for unordered views.
    pub fn cut(&self, at: u64) -> [Self; 2] {
        let (left, right) = self.spans().partition(|l| l.parent < at);
        [left, right].map(|lists| self.subset(lists))
    }
}

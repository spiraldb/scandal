use std::ops::{BitOr, Not, Range};

use super::{Error, List};

/// A nonempty set of SQL outcomes. Missing evidence allows all three.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Truth(u8);

impl Truth {
    pub const TRUE: Self = Self(1);
    pub const FALSE: Self = Self(2);
    pub const NULL: Self = Self(4);
    pub const UNKNOWN: Self = Self(7);

    pub fn allows(self, outcome: Self) -> bool {
        self.0 & outcome.0 == outcome.0
    }
}

impl BitOr for Truth {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl Not for Truth {
    type Output = Self;
    fn not(self) -> Self {
        Self((self.0 & 1) << 1 | (self.0 & 2) >> 1 | (self.0 & 4))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Quantifier {
    Any,
    All,
}

/// Indexed runs in the same coordinates as the list. Use packed facts for
/// Resolved::lists(), physical facts for Mapping::list().
#[derive(Default)]
pub struct Facts {
    excluded: [Vec<Range<u64>>; 3],
    forced: [Vec<Range<u64>>; 2],
}

impl Facts {
    /// Sorted disjoint runs after intersecting evidence. No entry for holes.
    pub fn new(runs: impl IntoIterator<Item = (Range<u64>, Truth)>) -> Result<Self, Error> {
        let mut facts = Self::default();
        let mut last = 0;
        for (r, outcomes) in runs {
            if r.start < last || r.is_empty() {
                return Err(Error::Shape);
            }
            last = r.end;
            for (i, set) in facts.excluded.iter_mut().enumerate() {
                let bit = Truth(1 << i);
                if !outcomes.allows(bit) {
                    if let Some(end) = set.last_mut()
                        && end.end == r.start
                    {
                        end.end = r.end;
                    } else {
                        set.push(r.clone());
                    }
                } else if outcomes == bit && i < 2 {
                    facts.forced[i].push(r.clone());
                }
            }
        }
        Ok(facts)
    }

    /// ANY is OR, ALL is AND. Negate the lifted result with !.
    pub fn lift(&self, list: &List, quantifier: Quantifier) -> Truth {
        let Some(len) = list.length() else {
            return Truth::NULL;
        };
        let (witness, identity) = match quantifier {
            Quantifier::Any => (0, 1),
            Quantifier::All => (1, 0),
        };
        if len == 0 {
            return Truth(1 << identity);
        }
        let r = &list.elements;
        let first = |set: &Vec<Range<u64>>| set.partition_point(|s| s.end <= r.start);
        let hits = |set: &Vec<Range<u64>>| set.get(first(set)).is_some_and(|s| s.start < r.end);
        let possible = |i: usize| {
            let set = &self.excluded[i];
            set.get(first(set))
                .is_none_or(|s| s.start > r.start || s.end < r.end)
        };
        // NULL needs a possible NULL somewhere and no decisive witness anywhere.
        let mut result = 0;
        if possible(witness) {
            result |= 1 << witness;
        }
        if !hits(&self.excluded[identity]) {
            result |= 1 << identity;
        }
        if possible(2) && !hits(&self.forced[witness]) {
            result |= 4;
        }
        Truth(result)
    }
}

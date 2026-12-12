//! Compact aggregate requests in the ordinal space of one evidence source.

use vortex_mask::Mask;

use crate::kernel::zone_set::ZoneSet;

/// A subset of a source's physical zones. The Nth result in an aggregate
/// column describes the Nth selected ordinal, even across gaps in coverage.
#[derive(Clone, Debug)]
pub struct ZoneSelection {
    zone_count: usize,
    pub(crate) selected: ZoneSet,
}

impl ZoneSelection {
    pub(crate) fn new(zone_count: usize, selected: ZoneSet) -> Self {
        Self {
            zone_count,
            selected,
        }
    }

    /// Request the entire physical domain without allocating a mask.
    #[must_use]
    pub fn all(zone_count: usize) -> Self {
        Self::from_mask(Mask::new_true(zone_count))
    }

    /// The mask's length defines the source domain.
    #[must_use]
    pub fn from_mask(mask: Mask) -> Self {
        Self::new(mask.len(), ZoneSet::from_mask(mask))
    }

    /// Total number of physical zones in this source.
    #[must_use]
    pub fn zone_count(&self) -> usize {
        self.zone_count
    }

    /// Number of entries required in each response column.
    #[must_use]
    pub fn selected_count(&self) -> usize {
        self.selected.count()
    }

    /// Physical ordinals in increasing order, skipping unrequested zones.
    pub fn ordinals(&self) -> impl Iterator<Item = usize> + '_ {
        self.selected.ordinals()
    }

    #[must_use]
    pub fn contains(&self, ordinal: usize) -> bool {
        self.selected.contains(ordinal)
    }
}

impl FromIterator<bool> for ZoneSelection {
    fn from_iter<I: IntoIterator<Item = bool>>(iter: I) -> Self {
        Self::from_mask(Mask::from_iter(iter))
    }
}

//! Which page indexes a scan reads: the leaves whose `ColumnIndex` prunes pages and whose
//! `OffsetIndex` lets morsels and reads start at page boundaries.

use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use scandal::compile::CompiledConjunct;
use scandal::plan::{ColumnSelection, FieldOrdinal};

use crate::ParquetSchemaMap;

mod morsels;
mod read;

pub(crate) use morsels::{PageColumn, PageCost, PageMorsels, PageTarget};
pub(crate) use read::{ChunkIndexes, IndexRead};

/// The leaf columns whose page indexes one scan of a file's surviving row groups reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageIndexLeaves {
    /// Leaves whose `ColumnIndex` (per-page statistics) the scan prunes or keeps zone evidence
    /// with.
    pub filter: Vec<usize>,
    /// Leaves whose `OffsetIndex` (page locations) the scan reads by; includes [`Self::filter`].
    pub offset: Vec<usize>,
}

/// What a scan reads and filters on, from which [`PageIndexLeaves::for_scan`] picks the page
/// indexes worth fetching.
#[derive(Clone, Copy, Debug)]
pub struct PageIndexScan<'a> {
    /// Top-level columns the scan reads.
    pub cols: &'a ColumnSelection,
    /// Conjuncts the scan prunes pages with.
    pub conjuncts: &'a [CompiledConjunct],
    /// Top-level columns that need a `ColumnIndex` though no conjunct filters them, such as the
    /// key of a sorted probe or a column a dynamic filter tightens on.
    pub extra_indexed_cols: &'a [FieldOrdinal],
    /// Whether to read `OffsetIndex` for the read columns, so morsels can split row groups.
    pub load_offset_index: bool,
    /// Row groups that survived pruning.
    pub surviving_row_groups: usize,
    /// The same sizing policy used to cut the resulting live runs.
    pub morsels: PageMorsels,
}

/// Sorted physical leaves for the remaining predicates and projection.
pub(crate) struct PageDemand {
    /// Leaves referenced by predicates executable in this generation.
    pub active: Vec<usize>,
    /// Leaves used for proofs, including any already decoded.
    pub filters: Vec<usize>,
    /// All leaves participating in window sizing, including filter leaves.
    pub offsets: Vec<usize>,
    // A predicate may reference no physical leaves. Its presence still
    // distinguishes this request from an unfiltered projection.
    indexed: bool,
}

impl PageDemand {
    /// A predicate needs locations alongside statistics. Only an optional
    /// projection can omit locations when whole groups already suffice.
    #[must_use]
    pub fn from_columns(
        projection: Option<&ColumnSelection>,
        conjuncts: &[CompiledConjunct],
        extra: &[FieldOrdinal],
        mut leaves: impl FnMut(&ColumnSelection) -> Vec<usize>,
    ) -> Self {
        let mut filters = Vec::new();
        for conjunct in conjuncts {
            filters.extend(leaves(&conjunct.filter_cols));
        }
        filters.sort_unstable();
        filters.dedup();
        let active = filters.clone();
        if !extra.is_empty() {
            filters.extend(leaves(&ColumnSelection::from_indices(extra.to_vec())));
        }
        filters.sort_unstable();
        filters.dedup();

        let mut offsets = projection.map(leaves).unwrap_or_default();
        offsets.extend_from_slice(&filters);
        offsets.sort_unstable();
        offsets.dedup();
        Self {
            active,
            filters,
            offsets,
            indexed: !conjuncts.is_empty() || !extra.is_empty(),
        }
    }

    /// Price the group's own chunks during refinement and the whole
    /// directory at open. Both use the surviving group count for parallelism.
    pub fn needed(
        &self,
        groups: usize,
        morsels: PageMorsels,
        costs: impl Iterator<Item = PageCost>,
    ) -> bool {
        groups != 0
            && !self.offsets.is_empty()
            && (self.indexed || morsels.needs_offsets(groups, costs))
    }
}

impl PageIndexLeaves {
    /// The page indexes `scan` should read, or `None` when reading none costs nothing: no
    /// conjunct or extra column needs a `ColumnIndex`, and either offsets are not wanted or the
    /// row groups are already small enough to be morsels whole.
    #[must_use]
    pub fn for_scan(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        scan: PageIndexScan<'_>,
    ) -> Option<Self> {
        if scan.surviving_row_groups == 0 {
            return None;
        }
        let schema = metadata.file_metadata().schema_descr();
        let demand = PageDemand::from_columns(
            scan.load_offset_index.then_some(scan.cols),
            scan.conjuncts,
            scan.extra_indexed_cols,
            |columns| schema_map.expand_leaf_columns(columns, schema),
        );
        let costs = metadata
            .row_groups()
            .iter()
            .map(|group| Self::cost(group, &demand.offsets));
        demand
            .needed(scan.surviving_row_groups, scan.morsels, costs)
            .then_some(Self {
                filter: demand.filters,
                offset: demand.offsets,
            })
    }

    pub(crate) fn cost(group: &RowGroupMetaData, leaves: &[usize]) -> PageCost {
        let mut cost = PageCost::new(u64::try_from(group.num_rows()).unwrap_or(0));
        for column in leaves.iter().filter_map(|&c| group.columns().get(c)) {
            cost.include(
                u64::try_from(column.uncompressed_size()).unwrap_or(0),
                u64::try_from(column.num_values()).unwrap_or(0),
            );
        }
        cost
    }
}

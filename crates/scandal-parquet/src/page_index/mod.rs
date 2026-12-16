//! Which page indexes a scan reads: the leaves whose `ColumnIndex` prunes pages and whose
//! `OffsetIndex` lets morsels and reads start at page boundaries.

use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use scandal::compile::CompiledConjunct;
use scandal::kernel::morsel::{PageCost, PageMorsels};
use scandal::plan::{ColumnSelection, FieldOrdinal};

use crate::ParquetSchemaMap;

mod read;

pub(crate) use read::ChunkIndexes;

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
        let (leaves, needed) = Self::for_groups(metadata, schema_map, scan, metadata.row_groups());
        needed.then_some(leaves)
    }

    /// A deferred group prices optional cuts against its own chunks. The
    /// full surviving group count still controls available parallelism.
    pub(crate) fn for_groups(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        scan: PageIndexScan<'_>,
        groups: &[RowGroupMetaData],
    ) -> (Self, bool) {
        let unfiltered = scan.conjuncts.is_empty() && scan.extra_indexed_cols.is_empty();
        if scan.surviving_row_groups == 0 || (!scan.load_offset_index && unfiltered) {
            return (Self::default(), false);
        }
        let parquet_schema = metadata.file_metadata().schema_descr();
        let mut filter = Vec::new();
        for conjunct in scan.conjuncts {
            filter.extend(schema_map.expand_leaf_columns(&conjunct.filter_cols, parquet_schema));
        }
        if !scan.extra_indexed_cols.is_empty() {
            let extra = ColumnSelection::from_indices(scan.extra_indexed_cols.to_vec());
            filter.extend(schema_map.expand_leaf_columns(&extra, parquet_schema));
        }
        filter.sort_unstable();
        filter.dedup();

        let mut offset = if scan.load_offset_index {
            schema_map.expand_leaf_columns(scan.cols, parquet_schema)
        } else {
            Vec::new()
        };
        offset.extend_from_slice(&filter);
        offset.sort_unstable();
        offset.dedup();
        if filter.is_empty() && offset.is_empty() {
            return (Self::default(), false);
        }
        if unfiltered {
            let costs = groups.iter().map(|group| {
                let mut cost = PageCost::new(u64::try_from(group.num_rows()).unwrap_or(0));
                for column in offset.iter().filter_map(|&c| group.columns().get(c)) {
                    cost.include(
                        u64::try_from(column.uncompressed_size()).unwrap_or(0),
                        u64::try_from(column.num_values()).unwrap_or(0),
                    );
                }
                cost
            });
            if !scan.morsels.needs_offsets(scan.surviving_row_groups, costs) {
                return (Self { filter, offset }, false);
            }
        }
        (Self { filter, offset }, true)
    }
}

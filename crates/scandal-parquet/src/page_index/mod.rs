//! Which page indexes a scan reads: the leaves whose `ColumnIndex` prunes pages and whose
//! `OffsetIndex` lets morsels and reads start at page boundaries.

use parquet::file::metadata::ParquetMetaData;
use scandal::compile::CompiledConjunct;
use scandal::plan::{ColMask, FieldId};

use crate::{ParquetPlanBuilder, ParquetSchemaMap};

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
    pub cols: &'a ColMask,
    /// Conjuncts the scan prunes pages with.
    pub conjuncts: &'a [CompiledConjunct],
    /// Top-level columns that need a `ColumnIndex` though no conjunct filters them, such as the
    /// key of a sorted probe or a column a dynamic filter tightens on.
    pub extra_indexed_cols: &'a [FieldId],
    /// Whether to read `OffsetIndex` for the read columns, so morsels can split row groups.
    pub load_offset_index: bool,
    /// Row groups that survived pruning.
    pub surviving_row_groups: usize,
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
        let unfiltered = scan.conjuncts.is_empty() && scan.extra_indexed_cols.is_empty();
        if scan.surviving_row_groups == 0 || (!scan.load_offset_index && unfiltered) {
            return None;
        }
        let parquet_schema = metadata.file_metadata().schema_descr();
        let mut filter = Vec::new();
        for conjunct in scan.conjuncts {
            filter.extend(schema_map.expand_leaf_columns(&conjunct.filter_cols, parquet_schema));
        }
        if !scan.extra_indexed_cols.is_empty() {
            let extra = ColMask::from_indices(scan.extra_indexed_cols.to_vec());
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
            return None;
        }
        if unfiltered && Self::row_groups_are_morsels(metadata, schema_map, &scan) {
            return None;
        }
        Some(Self { filter, offset })
    }

    /// Whether there are enough row groups, each small enough, that splitting them by page
    /// buys no parallelism.
    fn row_groups_are_morsels(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        scan: &PageIndexScan<'_>,
    ) -> bool {
        let workers = ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS;
        if scan.surviving_row_groups < workers.clamp(16, 64) {
            return false;
        }
        let all_cols;
        let referenced = match scan.cols.indices() {
            Some(ids) => ids,
            None => {
                all_cols = (0..metadata.file_metadata().schema_descr().num_columns())
                    .map(FieldId)
                    .collect::<Vec<_>>();
                &all_cols
            }
        };
        ParquetPlanBuilder::can_skip_offset_index(metadata, schema_map, referenced, workers, false)
    }
}

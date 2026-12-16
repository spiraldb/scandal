use parquet::basic::{ConvertedType, Repetition};
use parquet::file::metadata::RowGroupMetaData;
use scandal::plan::FieldOrdinal;
use vortex_array::dtype::DType;

use super::ParquetFile;

impl ParquetFile {
    /// Each element of a singly repeated field contributes one entry to
    /// its leaf, even a null element. Null and empty parents contribute
    /// one placeholder each, distinguished by the definition level.
    pub(super) fn list_counts(&self, field: FieldOrdinal) -> Option<(u64, u64)> {
        let dtype = self
            .schema_map
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(field.0)?;
        let DType::List(item, _) = &dtype else {
            return None;
        };
        let leaves = self.schema_map.leaf_range(field)?;
        if leaves.len() != 1 {
            return None;
        }
        let root = self
            .metadata
            .file_metadata()
            .schema_descr()
            .get_column_root(leaves.start)
            .get_basic_info();
        let optional = dtype.is_nullable();
        if root.converted_type() != ConvertedType::LIST
            || root.repetition()
                != if optional {
                    Repetition::OPTIONAL
                } else {
                    Repetition::REQUIRED
                }
        {
            return None;
        }
        let empty = usize::from(optional);
        let max_def = empty + 1 + usize::from(item.is_nullable());
        let mut lists = 0_u64;
        let mut elements = 0_u64;
        for group in self.metadata.row_groups() {
            let (parents, positions) = counts(group, leaves.start, empty, max_def)?;
            lists = lists.checked_add(parents)?;
            elements = elements.checked_add(positions)?;
        }
        Some((lists, elements))
    }
}

fn counts(
    group: &RowGroupMetaData,
    leaf: usize,
    empty: usize,
    max_def: usize,
) -> Option<(u64, u64)> {
    let column = group.columns().get(leaf)?;
    let descriptor = column.column_descr();
    let rows = group.num_rows();
    let values = column.num_values();
    let levels = column.definition_level_histogram()?.values();
    if descriptor.max_rep_level() != 1
        || usize::try_from(descriptor.max_def_level()).ok()? != max_def
        || rows < 0
        || values < rows
        || levels.len() != max_def + 1
        || levels.iter().any(|&n| n < 0)
        || levels.iter().copied().try_fold(0_i64, i64::checked_add)? != values
        || column
            .repetition_level_histogram()
            .is_some_and(|h| h.values() != [rows, values - rows])
    {
        return None;
    }
    let nulls = if empty == 0 { 0 } else { levels[0] };
    let placeholders = nulls + levels[empty];
    if placeholders > rows || (placeholders == rows && values != rows) {
        return None;
    }
    Some(((rows - nulls) as u64, (values - placeholders) as u64))
}

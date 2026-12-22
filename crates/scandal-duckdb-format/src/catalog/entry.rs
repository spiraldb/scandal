//! Catalog entry, `CreateInfo`, `TableCatalogEntry`, and constraint deserialization.

use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, StructFields};
use vortex_error::vortex_err;

use super::{DuckDbColumnDef, DuckDbTableMeta};
use crate::deser::{BinaryDeserializer, MESSAGE_TERMINATOR_FIELD_ID, MetaReadError, MetaResult};
use crate::types::{DuckDbType, skip_duckdb_value};

pub(super) fn parse_catalog_entry(
    de: &mut BinaryDeserializer<'_, '_>,
) -> MetaResult<Option<DuckDbTableMeta>> {
    de.expect_field(99, "catalog_type")?;
    let catalog_type = de.read_u8()?;
    match catalog_type {
        1 => {
            // TABLE_ENTRY
            let tbl = parse_table_catalog_entry(de)?;
            Ok(Some(tbl))
        }
        2 => {
            // SCHEMA_ENTRY
            de.expect_field(100, "schema")?;
            if !de.read_bool()? {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Null schema CreateInfo"
                )));
            }
            let _ = parse_create_info_header(de)?;
            if de.try_consume_field(200)? {
                let n = de.read_list_len()?;
                if n > 0 {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unsupported schema options expression"
                    )));
                }
            }
            de.end_object()?; // CreateSchemaInfo
            de.end_object()?; // CatalogEntry
            Ok(None)
        }
        6 => {
            // SEQUENCE_ENTRY
            de.expect_field(100, "sequence")?;
            if de.read_bool()? {
                let _ = parse_create_info_header(de)?;
                while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                    match de.next_field()? {
                        200 => de.skip_bytes_blob()?,
                        201 => {
                            let _ = de.read_u64()?;
                        }
                        202..=205 => {
                            let _ = de.read_i64()?;
                        }
                        206 => {
                            let _ = de.read_bool()?;
                        }
                        207 => {
                            if de.read_bool()? {
                                let _ = de.read_i64()?;
                            }
                        }
                        other => {
                            return Err(MetaReadError::Corrupt(vortex_err!(
                                "Unexpected sequence field {other}"
                            )));
                        }
                    }
                }
                de.end_object()?;
            }
            de.end_object()?;
            Ok(None)
        }
        8 => {
            // TYPE_ENTRY
            de.expect_field(100, "type")?;
            if de.read_bool()? {
                let _ = parse_create_info_header(de)?;
                while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                    match de.next_field()? {
                        200 => de.skip_bytes_blob()?,
                        201 => {
                            let _ = DuckDbType::deserialize(de)?;
                        }
                        other => {
                            return Err(MetaReadError::Corrupt(vortex_err!(
                                "Unexpected custom type field {other}"
                            )));
                        }
                    }
                }
                de.end_object()?;
            }
            de.end_object()?;
            Ok(None)
        }
        other => Err(MetaReadError::Corrupt(vortex_err!(
            "Unsupported DuckDB CatalogType {other} in checkpoint"
        ))),
    }
}

struct CreateInfoHeader {
    schema: String,
    qualified_path: Vec<String>,
}

fn parse_create_info_header(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<CreateInfoHeader> {
    de.expect_field(100, "CreateInfo.type")?;
    let _type = de.read_u8()?;
    let mut schema = String::from("main");
    let mut qualified_path = Vec::new();

    while de.peek_field()? < 200 && de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            101 => {
                let _catalog = de.read_string()?;
            }
            102 => {
                let s = de.read_string()?;
                if !s.is_empty() {
                    schema = s;
                }
            }
            103 | 104 => {
                let _flag = de.read_bool()?;
            }
            105 => {
                let _on_conflict = de.read_u8()?;
            }
            106 => {
                de.skip_bytes_blob()?;
            }
            107 => {
                skip_duckdb_value(de)?;
            }
            108 => {
                skip_string_map(de)?;
            }
            109 => {
                skip_dependency_list(de)?;
            }
            110 => {
                de.skip_bytes_blob()?;
            }
            111 => {
                // QualifiedName: 100 path: vector<string>
                if de.try_consume_field(100)? {
                    let n = de.read_list_len()?;
                    for _ in 0..n {
                        qualified_path.push(de.read_string()?);
                    }
                }
                de.end_object()?;
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected CreateInfo field {other}"
                )));
            }
        }
    }
    Ok(CreateInfoHeader {
        schema,
        qualified_path,
    })
}

fn parse_table_catalog_entry(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<DuckDbTableMeta> {
    de.expect_field(100, "table")?;
    if !de.read_bool()? {
        return Err(MetaReadError::Corrupt(vortex_err!(
            "Null CreateTableInfo in DuckDB TABLE_ENTRY"
        )));
    }
    let ci = parse_create_info_header(de)?;
    let mut table_name = String::new();
    let mut raw_cols: Vec<(String, DuckDbType)> = Vec::new();
    let mut not_null_logical_indices: Vec<usize> = Vec::new();

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            200 => table_name = de.read_string()?,
            201 => {
                // ColumnList: 100 columns: vector<ColumnDefinition>
                if de.try_consume_field(100)? {
                    let col_cnt = de.read_list_len()?;
                    raw_cols.reserve(col_cnt);
                    for _ in 0..col_cnt {
                        let mut cname = String::new();
                        let mut ctype: Option<DuckDbType> = None;
                        let mut category = 0u8;
                        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                            match de.next_field()? {
                                100 => cname = de.read_string()?,
                                101 => ctype = Some(DuckDbType::deserialize(de)?),
                                102 => {
                                    if de.read_bool()? {
                                        return Err(MetaReadError::Corrupt(vortex_err!(
                                            "DEFAULT / GENERATED column expressions are not supported in table {table_name}"
                                        )));
                                    }
                                }
                                103 => category = de.read_u8()?,
                                104 => {
                                    let _comp = de.read_u8()?;
                                }
                                105 => skip_duckdb_value(de)?,
                                106 => skip_string_map(de)?,
                                other => {
                                    return Err(MetaReadError::Corrupt(vortex_err!(
                                        "Unexpected ColumnDefinition field {other}"
                                    )));
                                }
                            }
                        }
                        de.end_object()?;
                        if category == 0 {
                            let dt = ctype.ok_or_else(|| {
                                MetaReadError::Corrupt(vortex_err!(
                                    "Missing LogicalType on column {cname}"
                                ))
                            })?;
                            raw_cols.push((cname, dt));
                        }
                    }
                }
                de.end_object()?;
            }
            202 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    if let Some(nn_idx) = parse_constraint_for_not_null(de)? {
                        not_null_logical_indices.push(nn_idx);
                    }
                }
            }
            203 => {
                if de.read_bool()? {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected SelectStatement on persistent CreateTableInfo"
                    )));
                }
            }
            204..=206 => {
                let n = de.read_list_len()?;
                if n > 0 {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unsupported partition/sort/table expression options on {table_name}"
                    )));
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected CreateTableInfo field {other}"
                )));
            }
        }
    }
    de.end_object()?; // end CreateTableInfo

    let schema_name = if ci.qualified_path.len() >= 2 {
        ci.qualified_path[ci.qualified_path.len() - 2].clone()
    } else {
        ci.schema
    };
    if table_name.is_empty()
        && let Some(last) = ci.qualified_path.last()
    {
        table_name.clone_from(last);
    }

    // ReadTableData fields on CatalogEntry (`checkpoint_manager.cpp:769-780`):
    de.expect_field(101, "table_pointer")?;
    let table_pointer = de.read_meta_block_pointer()?;
    de.expect_field(102, "total_rows")?;
    let total_rows = de.read_u64()?;
    let mut next_row_id = total_rows;

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            103 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    let _ = de.read_data_block_pointer()?;
                }
            }
            104 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    skip_index_storage_info(de)?;
                }
            }
            105 => {
                next_row_id = de.read_u64()?;
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected table entry field {other}"
                )));
            }
        }
    }
    de.end_object()?; // end TABLE_ENTRY

    let mut columns = Vec::with_capacity(raw_cols.len());
    let mut field_names = Vec::with_capacity(raw_cols.len());
    let mut field_dtypes = Vec::with_capacity(raw_cols.len());

    for (idx, (name, dty)) in raw_cols.into_iter().enumerate() {
        let nullable = !not_null_logical_indices.contains(&idx);
        let nullability = if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let vx_dt = dty.to_vortex_dtype(nullability)?;
        field_names.push(FieldName::from(name.as_str()));
        field_dtypes.push(vx_dt.clone());
        columns.push(DuckDbColumnDef {
            name,
            duckdb_type: dty,
            nullable,
            vortex_dtype: vx_dt,
        });
    }

    let struct_dtype = DType::Struct(
        StructFields::new(FieldNames::from(field_names), field_dtypes),
        Nullability::NonNullable,
    );

    Ok(DuckDbTableMeta {
        schema_name,
        table_name,
        total_rows,
        next_row_id,
        table_pointer,
        columns,
        struct_dtype,
        row_groups: Vec::new(),
        table_stats: Vec::new(),
        segment_cache: Arc::new(RwLock::new(FxHashMap::default())),
    })
}

/// Keep completed catalog entries and row groups across a missing block.
/// A table's sample may span many blocks before the first row group.
fn parse_constraint_for_not_null(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<Option<usize>> {
    if !de.read_bool()? {
        return Ok(None);
    }
    de.expect_field(100, "Constraint.type")?;
    let ctype = de.read_u8()?;
    let mut not_null_idx = None;
    match ctype {
        1 => {
            // NOT_NULL (`ConstraintType::NOT_NULL = 1`)
            de.expect_field(200, "NotNullConstraint.index")?;
            let idx = usize::try_from(de.read_u64()?)
                .map_err(|e| MetaReadError::Corrupt(vortex_err!("NOT NULL index overflow: {e}")))?;
            not_null_idx = Some(idx);
        }
        3 => {
            // UNIQUE / PRIMARY KEY (`ConstraintType::UNIQUE = 3`)
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    200 => {
                        let _is_pk = de.read_bool()?;
                    }
                    201 => {
                        let _idx = de.read_u64()?;
                    }
                    202 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            de.skip_bytes_blob()?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected UniqueConstraint field {other}"
                        )));
                    }
                }
            }
        }
        4 => {
            // FOREIGN_KEY (`ConstraintType::FOREIGN_KEY = 4`)
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    200 | 201 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            de.skip_bytes_blob()?;
                        }
                    }
                    202 => {
                        let _fk_type = de.read_u8()?;
                    }
                    203 | 204 => de.skip_bytes_blob()?,
                    205 | 206 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            let _ = de.read_u64()?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected ForeignKeyConstraint field {other}"
                        )));
                    }
                }
            }
        }
        other => {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Unsupported table ConstraintType {other}"
            )));
        }
    }
    de.end_object()?;
    Ok(not_null_idx)
}

fn skip_string_map(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    let n = de.read_list_len()?;
    for _ in 0..n {
        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match de.next_field()? {
                0 | 1 => de.skip_bytes_blob()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected string map field {other}"
                    )));
                }
            }
        }
        de.end_object()?;
    }
    Ok(())
}

fn skip_dependency_list(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    if de.try_consume_field(100)? {
        let n = de.read_list_len()?;
        for _ in 0..n {
            // LogicalDependency: 100 entry (CatalogEntryInfo), 101 catalog, 102 flags
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    100 => {
                        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                            match de.next_field()? {
                                100 => {
                                    let _ = de.read_u8()?;
                                }
                                101 | 102 | 104 => de.skip_bytes_blob()?,
                                103 => {
                                    let m = de.read_list_len()?;
                                    for _ in 0..m {
                                        de.skip_bytes_blob()?;
                                    }
                                }
                                other => {
                                    return Err(MetaReadError::Corrupt(vortex_err!(
                                        "Unexpected CatalogEntryInfo field {other}"
                                    )));
                                }
                            }
                        }
                        de.end_object()?;
                    }
                    101 => de.skip_bytes_blob()?,
                    102 => {
                        if de.try_consume_field(100)? {
                            let _ = de.read_u8()?;
                        }
                        de.end_object()?;
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected LogicalDependency field {other}"
                        )));
                    }
                }
            }
            de.end_object()?;
        }
    }
    de.end_object()
}

fn skip_index_storage_info(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            100 => de.skip_bytes_blob()?,
            101 => {
                let _root = de.read_u64()?;
            }
            102 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            100 => {
                                let _ = de.read_u64()?;
                            }
                            101 | 103..=105 => {
                                let m = de.read_list_len()?;
                                for _ in 0..m {
                                    let _ = de.read_u64()?;
                                }
                            }
                            102 => {
                                let m = de.read_list_len()?;
                                for _ in 0..m {
                                    let _ = de.read_data_block_pointer()?;
                                }
                            }
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected FixedSizeAllocatorInfo field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            103 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            0 => de.skip_bytes_blob()?,
                            1 => skip_duckdb_value(de)?,
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected IndexStorageInfo option field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected IndexStorageInfo field {other}"
                )));
            }
        }
    }
    de.end_object()
}

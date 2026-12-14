// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#pragma once
#include "duckdb.h"
#include "duckdb.h"
#include "copy_function.h"
#include "spatial_overrides.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    // Set only for strings and primitive types
    duckdb_value min;
    duckdb_value max;
    // upper bit: "length is set". lower 32 bits: DuckDB's max string length.
    // set only for strings
    uint64_t max_string_length;
    bool has_null;
    // owned column type
    duckdb_logical_type type;
    // TODO(myrrc) remove after https://github.com/duckdb/duckdb/pull/28099
    // is merged
    uint64_t row_count;
} duckdb_column_statistics;

// File-level statistics of a written Vortex file, for the DuckLake
// WRITTEN_FILE_STATISTICS return path. Filled by Rust from the WriteSummary.
typedef struct {
    uint64_t row_count;
    uint64_t file_size_bytes;
    uint64_t footer_size_bytes;
    uint64_t num_columns;
} duckdb_vx_written_file_statistics;

// Per-column statistics of a written Vortex file.
typedef struct {
    // Owned VARCHAR holding column's dot-separated path.
    duckdb_value column_key;
    // Owned values, null if absent; the caller must destroy them.
    duckdb_value min;
    duckdb_value max;
    bool has_null_count;
    uint64_t null_count;
    uint64_t num_values;
    bool has_column_size;
    uint64_t column_size_bytes;
    // Whether a NaN-count statistic was available (float columns), and whether it saw any NaN.
    bool has_nan_stat;
    bool contains_nan;
} duckdb_vx_written_column_statistics;

duckdb_state duckdb_vx_register_table_functions(duckdb_database ffi_db);
duckdb_state duckdb_vx_register_version_function(duckdb_database ffi_db, const char *version);

duckdb_state duckdb_vx_register_scan_replacement(duckdb_database duckdb_database);

duckdb_state duckdb_vx_optimizer_extension_register(duckdb_database ffi_db);

#ifdef __cplusplus
}
#endif

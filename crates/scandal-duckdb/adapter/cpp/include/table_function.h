// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#pragma once
#include "duckdb.h"
#include "vortex_duckdb.h"
#include "table_filter.h"
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct duckdb_bind_result_ *duckdb_bind_result;
// Returns the connection-owned store, initializing it once.
void *duckdb_vx_connection_store(duckdb_client_context context, duckdb_vx_data (*create)(void));

bool duckdb_vx_union_by_name(duckdb_bind_result result);
duckdb_value duckdb_vx_file_constant(duckdb_bind_result result, size_t index);

double duckdb_vx_hugeint_average(duckdb_hugeint sum, uint64_t count);

// Add a result column to the bind info.
void duckdb_vx_tfunc_bind_result_add_column(duckdb_bind_result ffi_result,
                                            const char *name_str,
                                            size_t name_len,
                                            duckdb_logical_type ffi_type);

typedef struct duckdb_vx_string_map_ *duckdb_vx_string_map;
// Add a key-value pair to the string map
void duckdb_vx_string_map_insert(duckdb_vx_string_map map, const char *key, const char *value);

// Input data passed into the init_global and init_local callbacks.
typedef struct {
    const void *bind_data;

    /**
     * Projected columns that are requested to be read. These are not
     * all columns, only the ones DuckDB optimizer thinks we should read.
     */
    idx_t *column_ids;
    size_t column_ids_count;

    /**
     * Post filter projected columns. Our table function implements filter
     * pushdown so this list is a subset of columns referenced in column_ids
     * after filter pushdown and filter pruning. May be empty, in which case
     * column_ids should be used.
     * Indices in this list reference values from column_ids. I.e. if
     * column_ids=[1,5,6], projection_ids=[1], output column should be
     * column_ids[1] = 5
     *
     * Example usage:
     * https://github.com/duckdb/duckdb/blob/dc11eadd8f0a7c600f0034810706605ebe10d5b9/src/include/duckdb/function/table_function.hpp#L147
     */
    const idx_t *projection_ids;
    size_t projection_ids_count;

    duckdb_vx_table_filter_set filters;
    duckdb_client_context client_context;
    size_t max_threads;
    // Projected trees as preorder pairs of field ordinal and child count.
    const idx_t *extracts;
    size_t extracts_len;
} duckdb_vx_tfunc_init_input;

// Result data returned from the cardinality callback.
typedef struct {
    idx_t estimated_cardinality;
    bool has_estimated_cardinality;
    idx_t max_cardinality;
    bool has_max_cardinality;
} duckdb_vx_node_statistics;

typedef struct {
    const char *name;
    duckdb_type kind;
    bool required;
} duckdb_vx_table_option;

// Takes ownership of registration, including on failure. Option names are copied.
// Next registrations supply the stem for the scan, take and revision functions.
duckdb_state duckdb_vx_register_table_scan(duckdb_database ffi_db,
                                           const char *name,
                                           const char *extension,
                                           duckdb_vx_data registration,
                                           idx_t extra_args,
                                           bool next,
                                           const duckdb_vx_table_option *options,
                                           size_t option_count,
                                           bool replayable);

typedef struct duckdb_vx_agg_input_ *duckdb_vx_agg_input;
idx_t duckdb_vx_aggregate_len(duckdb_vx_agg_input ffi);
duckdb_vx_expr duckdb_vx_aggregate_at(duckdb_vx_agg_input ffi, idx_t index, idx_t *proj_idx);
duckdb_vx_table_filter_set duckdb_vx_aggregate_table_filters(duckdb_vx_agg_input ffi);
idx_t duckdb_vx_aggregate_column_id(duckdb_vx_agg_input ffi, idx_t scan_index);

#ifdef __cplusplus
}
#endif

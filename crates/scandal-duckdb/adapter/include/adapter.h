// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
//
// THIS FILE IS AUTO-GENERATED, DO NOT MAKE EDITS DIRECTLY
//

// clang-format off

#include "duckdb.h"
#include "file_system.h"
#include "table_function.h"


#pragma once

#define COUNT_STAR_PROJ_IDX UINT64_MAX

typedef struct {
  uint64_t distinct;
  duckdb_value low;
  duckdb_value high;
  bool no_nulls;
} DuckDbScanStats;

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

extern void duckdb_table_function_to_string(const void *bind, duckdb_vx_string_map map);

extern
bool duckdb_table_function_pushdown_complex_filter(void *bind,
                                                   duckdb_vx_expr expr,
                                                   duckdb_vx_error *error);

extern
bool duckdb_table_function_pushdown_projection_expression(void *bind,
                                                          duckdb_vx_expr expr,
                                                          size_t column_id,
                                                          duckdb_vx_error *error);

extern
bool duckdb_table_function_pushdown_projection_aggregates(void *bind,
                                                          duckdb_vx_agg_input input,
                                                          duckdb_vx_error *error);

extern
bool duckdb_table_function_pushdown_grouped_aggregates(void *bind,
                                                       const duckdb_vx_expr *keys,
                                                       size_t keys_len,
                                                       const char *const *measure_kinds,
                                                       const duckdb_vx_expr *measure_exprs,
                                                       size_t measures_len,
                                                       duckdb_vx_table_filter_set table_filters,
                                                       const uint64_t *column_ids,
                                                       size_t column_ids_len,
                                                       uint64_t offset,
                                                       uint64_t limit,
                                                       const duckdb_vx_expr *predicates,
                                                       size_t predicates_len,
                                                       duckdb_vx_expr having,
                                                       duckdb_vx_error *error);

extern bool duckdb_table_function_pushdown_expression(duckdb_vx_expr expr);

extern bool duckdb_vx_scan_rows(const void *bind);

extern bool duckdb_vx_exact_limit(const void *bind);

extern
bool duckdb_vx_project(void *bind,
                       const duckdb_vx_expr *expressions,
                       size_t count,
                       size_t first);

extern
bool duckdb_vx_group_topn_key(void *bind,
                              size_t slot,
                              bool descending,
                              bool nulls_first,
                              uint64_t limit,
                              uint64_t offset,
                              size_t ordinal);

extern
bool duckdb_vx_topn_key(void *bind,
                        duckdb_vx_expr expression,
                        bool descending,
                        bool nulls_first,
                        uint64_t limit,
                        uint64_t offset,
                        size_t ordinal,
                        size_t count);

extern
duckdb_vx_data duckdb_table_function_serialize(const void *bind,
                                               const uint8_t **state_out,
                                               size_t *state_len_out,
                                               duckdb_vx_error *error_out);

extern
bool duckdb_table_function_deserialize(void *bind,
                                       const uint8_t *state,
                                       size_t state_len,
                                       const duckdb_logical_type *types,
                                       size_t types_len,
                                       duckdb_vx_error *error_out);

extern void duckdb_reader_execute(void *reader);

extern void duckdb_reader_free(void *reader);

extern
duckdb_vx_data duckdb_table_scan_bind(const void *format,
                                      duckdb_client_context client_context,
                                      const char *const *paths,
                                      const size_t *path_lens,
                                      size_t path_count,
                                      const char *const *args,
                                      const size_t *arg_lens,
                                      size_t arg_count,
                                      bool allow_statistics,
                                      bool positioned,
                                      duckdb_bind_result result,
                                      duckdb_vx_error *error);

extern void *duckdb_table_scan_bind_state(void *table);

extern duckdb_vx_data duckdb_table_scan_bind_clone(const void *table);

extern
DuckDbScanStats duckdb_table_scan_statistics(const void *table,
                                             const uint64_t *path,
                                             size_t depth,
                                             bool bounds);

extern void duckdb_table_scan_cardinality(const void *table, duckdb_vx_node_statistics *stats);

extern
duckdb_vx_data duckdb_table_scan_init_global(const void *table,
                                             const duckdb_vx_tfunc_init_input *input,
                                             uint64_t output_limit,
                                             bool ordered,
                                             duckdb_vx_error *error);

extern idx_t duckdb_table_scan_max_threads(const void *global);

extern double duckdb_table_scan_progress(const void *global);

extern void duckdb_table_scan_metrics(const void *global, duckdb_vx_string_map map);

extern uint64_t duckdb_table_scan_files(const void *table);

extern uint64_t duckdb_table_scan_sequence(const void *local, size_t *file);

extern bool duckdb_vx_partition_key(const void *bind, size_t column);

extern duckdb_vx_data duckdb_table_scan_init_local(const void *global, duckdb_vx_error *error);

extern
duckdb_vx_scan_status duckdb_table_scan_scan(const void *global,
                                             void *local,
                                             duckdb_data_chunk chunk,
                                             duckdb_vx_interrupt interrupt,
                                             duckdb_vx_error *error);

extern duckdb_vx_data duckdb_table_take_init(size_t workers, duckdb_vx_error *error);

extern
size_t duckdb_table_take(const void *table,
                         duckdb_client_context context,
                         void *state,
                         const size_t *fields,
                         size_t nfields,
                         uint64_t previous_id,
                         uint64_t id,
                         const uint64_t *ids,
                         size_t count,
                         duckdb_data_chunk chunk,
                         uint32_t *keep,
                         size_t previous,
                         duckdb_vx_error *error);

extern bool duckdb_position_expression(void *bind, duckdb_vx_expr expr);

extern
void duckdb_position_revision(duckdb_client_context context,
                              const void *table,
                              void *result,
                              void (*assign)(void*, const uint8_t*, size_t),
                              duckdb_vx_error *error);

extern
bool duckdb_vx_unnest_pushdown(void *bind_data,
                               const size_t *indices,
                               const duckdb_logical_type *elem_types,
                               size_t len);

extern
bool duckdb_vx_unnest_pushdown_filter(void *bind_data,
                                      duckdb_vx_expr expr,
                                      duckdb_vx_error *error_out);

extern
void duckdb_vx_unnest_set_projected_subfields(void *bind_data,
                                              const size_t *indices,
                                              size_t count);

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

// clang-format on

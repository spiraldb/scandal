// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "scan_state.hpp"
#include "error.hpp"
#include "adapter.h"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

constexpr column_t COLUMN_IDENTIFIER_FILE_ROW_NUMBER = MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;

// This is a flaw of Duckdb API which doesn't allow passing non-const
// expressions. We never modify the value on Rust side.
static duckdb_vx_expr get_ffi_expr(const Expression &expr) {
    return reinterpret_cast<duckdb_vx_expr>(const_cast<Expression *>(&expr));
}

// Match DuckDB's INTEGER and BIGINT AVG, including platforms where long double
// carries more precision than double. The caller has already handled empty input.
double duckdb_vx_hugeint_average(duckdb_hugeint sum, uint64_t count) {
    const hugeint_t value(sum.upper, sum.lower);
    return static_cast<double>(Hugeint::Cast<long double>(value) / static_cast<long double>(count));
}

extern "C" constinit const idx_t DUCKDB_VX_FILE_ROW_NUMBER_COLUMN_ID = COLUMN_IDENTIFIER_FILE_ROW_NUMBER;
extern "C" constinit const idx_t *const DUCKDB_VX_VIRTUAL_COLUMN_START_REF = &duckdb::VIRTUAL_COLUMN_START;

extern "C" {
idx_t duckdb_vx_aggregate_len(duckdb_vx_agg_input ffi_input) {
    return reinterpret_cast<const TableFunctionUngroupedAggregateInput *>(ffi_input)->projections.size();
}

idx_t duckdb_vx_aggregate_column_id(duckdb_vx_agg_input ffi_input, idx_t scan_index) {
    const auto &input = *reinterpret_cast<const TableFunctionUngroupedAggregateInput *>(ffi_input);
    return input.get.GetColumnIds()[scan_index].GetPrimaryIndex();
}

duckdb_vx_expr duckdb_vx_aggregate_at(duckdb_vx_agg_input ffi_input, idx_t i, idx_t *proj_idx) {
    const auto &input = *reinterpret_cast<const TableFunctionUngroupedAggregateInput *>(ffi_input);
    const auto &[scan_index, expr] = input.projections[i];
    *proj_idx =
        scan_index == COUNT_STAR_PROJ_IDX ? scan_index : duckdb_vx_aggregate_column_id(ffi_input, scan_index);
    return get_ffi_expr(expr);
}

duckdb_vx_table_filter_set duckdb_vx_aggregate_table_filters(duckdb_vx_agg_input ffi_input) {
    const auto &input = *reinterpret_cast<const TableFunctionUngroupedAggregateInput *>(ffi_input);
    return reinterpret_cast<duckdb_vx_table_filter_set>(
        const_cast<TableFilterSet *>(&input.get.table_filters));
}
}

extern "C" void duckdb_vx_tfunc_bind_result_add_column(duckdb_bind_result ffi_result,
                                                       const char *name_str,
                                                       size_t name_len,
                                                       duckdb_logical_type ffi_type) {
    D_ASSERT(ffi_result);
    D_ASSERT(name_str);
    D_ASSERT(ffi_type);
    VortexBindResult &result = *reinterpret_cast<VortexBindResult *>(ffi_result);
    const LogicalType logical_type = *reinterpret_cast<LogicalType *>(ffi_type);

    result.names.emplace_back(string(name_str, name_len));
    result.return_types.emplace_back(logical_type);
}

extern "C" void duckdb_vx_string_map_insert(duckdb_vx_string_map map, const char *key, const char *value) {
    D_ASSERT(map);
    D_ASSERT(key);
    D_ASSERT(value);
    reinterpret_cast<InsertionOrderPreservingMap<string> *>(map)->insert(key, value);
}

void serialize_scan_state(Serializer &serializer, void *ffi_bind) {
    const uint8_t *state_data = nullptr;
    size_t state_len = 0;
    duckdb_vx_error error = nullptr;
    duckdb_vx_data raw = duckdb_table_function_serialize(ffi_bind, &state_data, &state_len, &error);
    const unique_ptr<CData> state_owner(reinterpret_cast<CData *>(raw));
    if (error) {
        throw SerializationException(IntoErrString(error));
    }
    if (state_len >= std::numeric_limits<uint32_t>::max()) {
        throw SerializationException("State exceeds uint32_t max value");
    }

    const string_t vortex_state = {reinterpret_cast<const char *>(state_data),
                                   static_cast<uint32_t>(state_len)};
    serializer.WriteProperty(104, "vortex_state", vortex_state);
}

void deserialize_scan_state(void *ffi_bind, const string &state, vector<LogicalType> &types) {
    vector<duckdb_logical_type> ffi_types(types.size());
    for (size_t i = 0; i < ffi_types.size(); ++i) {
        ffi_types[i] = reinterpret_cast<duckdb_logical_type>(&types[i]);
    }
    duckdb_vx_error error = nullptr;
    duckdb_table_function_deserialize(ffi_bind,
                                      reinterpret_cast<const uint8_t *>(state.data()),
                                      state.size(),
                                      ffi_types.data(),
                                      ffi_types.size(),
                                      &error);
    if (error) {
        throw SerializationException(IntoErrString(error));
    }
}

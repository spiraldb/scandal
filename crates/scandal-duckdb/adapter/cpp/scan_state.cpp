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

bool unnest_pushdown(LogicalGet &get, const vector<UnnestColumn> &columns) {
    vector<size_t> indices;
    vector<duckdb_logical_type> types;
    for (const auto &col : columns) {
        if (IsVirtualColumn(col.storage)) {
            return false;
        }
        indices.push_back(col.storage);
        types.push_back(reinterpret_cast<duckdb_logical_type>(const_cast<LogicalType *>(&col.element)));
    }
    if (!duckdb_vx_unnest_pushdown(
            table_scan_ffi_bind(get.bind_data.get()), indices.data(), types.data(), types.size())) {
        return false;
    }
    const auto bindings = get.GetColumnBindings();
    for (const auto &col : columns) {
        get.returned_types[col.storage] = col.element;
        get.GetMutableColumnIds()[col.slot] = ColumnIndex(col.storage);
        for (idx_t pos = 0; pos < bindings.size() && pos < get.types.size(); ++pos) {
            if (bindings[pos].column_index == col.slot) {
                get.types[pos] = col.element;
            }
        }
    }
    return true;
}

bool unnest_pushdown_filter(const LogicalGet &get, const Expression &expr) {
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const bool pushed = duckdb_vx_unnest_pushdown_filter(ffi_bind, get_ffi_expr(expr), &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return pushed;
}

void unnest_set_projected_subfields(const LogicalGet &get, const vector<size_t> &subfields) {
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_unnest_set_projected_subfields(ffi_bind, subfields.data(), subfields.size());
}

bool aggregate_pushdown(const TableFunctionUngroupedAggregateInput &input) {
    void *const ffi_bind = table_scan_ffi_bind(input.get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const auto ffi_input =
        reinterpret_cast<duckdb_vx_agg_input>(const_cast<TableFunctionUngroupedAggregateInput *>(&input));
    const bool res = duckdb_table_function_pushdown_projection_aggregates(ffi_bind, ffi_input, &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return res;
}

bool grouped_aggregate_pushdown(const LogicalGet &get,
                                const vector<unique_ptr<Expression>> &keys,
                                const vector<const char *> &measure_kinds,
                                const vector<unique_ptr<Expression>> &measure_exprs,
                                idx_t offset, idx_t limit, const vector<unique_ptr<Expression>> &predicates,
                                const Expression *having) {
    vector<duckdb_vx_expr> ffi_keys;
    ffi_keys.reserve(keys.size());
    for (const auto &k : keys) {
        ffi_keys.push_back(get_ffi_expr(*k));
    }
    vector<duckdb_vx_expr> ffi_measure_exprs;
    ffi_measure_exprs.reserve(measure_exprs.size());
    for (const auto &e : measure_exprs) {
        ffi_measure_exprs.push_back(e ? get_ffi_expr(*e) : nullptr);
    }
    vector<duckdb_vx_expr> ffi_predicates;
    for (const auto &predicate : predicates) { ffi_predicates.push_back(get_ffi_expr(*predicate)); }
    const auto &get_cols = get.GetColumnIds();
    vector<uint64_t> col_ids;
    col_ids.reserve(get_cols.size());
    for (const auto &c : get_cols) {
        if (!c.HasPrimaryIndex() || (c.HasChildren() &&
            (!duckdb_vx_scan_rows(table_scan_ffi_bind(get.bind_data.get())) ||
             get.table_filters.HasFilter(ProjectionIndex(col_ids.size())))) ||
            (IsVirtualColumn(c.GetPrimaryIndex()) && c.GetPrimaryIndex() != COLUMN_IDENTIFIER_EMPTY)) {
            return false;
        }
        col_ids.push_back(c.GetPrimaryIndex());
    }
    auto *ffi_filters = reinterpret_cast<duckdb_vx_table_filter_set>(
        const_cast<TableFilterSet *>(&get.table_filters));
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const bool res = duckdb_table_function_pushdown_grouped_aggregates(ffi_bind,
                                                                       ffi_keys.data(),
                                                                       ffi_keys.size(),
                                                                       measure_kinds.data(),
                                                                       ffi_measure_exprs.data(),
                                                                       ffi_measure_exprs.size(),
                                                                       ffi_filters,
                                                                       col_ids.data(),
                                                                       col_ids.size(),
                                                                       offset, limit, ffi_predicates.data(), ffi_predicates.size(),
                                                                       having ? get_ffi_expr(*having) : nullptr,
                                                                       &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return res;
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#pragma once

#include "data.hpp"
#include "duckdb.h"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/function/function.hpp"
#include "duckdb/function/table_function.hpp"

#include <limits>

using namespace duckdb;

bool bind_scan_column(const LogicalGet &get, BoundColumnRefExpression &column, bool allow_struct, bool allow_position = false);
unique_ptr<Expression> scan_filter(const LogicalGet &get, const Expression &filter);

static_assert(sizeof(idx_t) == 8);

struct VortexBindResult {
    vector<LogicalType> &return_types;
    vector<Identifier> &names;
    vector<Value> *constants = nullptr;
    bool union_by_name = false;
};

void plan_position_joins(Binder &binder, unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &node);
bool has_ordinality(const LogicalGet &get);
bool is_table_scan(const BoundTableFunction &function);
void set_table_scan_limit(FunctionData *bind_data, idx_t output_limit);
void *table_scan_ffi_bind(const FunctionData *bind_data);
void serialize_scan_state(Serializer &serializer, void *ffi_bind);
void deserialize_scan_state(void *ffi_bind, const string &state, vector<LogicalType> &types);

constexpr inline idx_t COUNT_STAR_PROJ_IDX = std::numeric_limits<idx_t>::max();

struct TableFunctionUngroupedAggregateInput {
    const LogicalGet &get;
    // Column scan index -> aggregate expression
    const vector<std::pair<idx_t, const Expression &>> &projections;
};

bool aggregate_pushdown(const TableFunctionUngroupedAggregateInput &input);
bool grouped_aggregate_pushdown(const LogicalGet &get,
                                const vector<unique_ptr<Expression>> &keys,
                                const vector<const char *> &measure_kinds,
                                const vector<unique_ptr<Expression>> &measure_exprs,
                                idx_t offset, idx_t limit, const vector<unique_ptr<Expression>> &predicates,
                                const Expression *having = nullptr);
struct UnnestColumn {
    idx_t slot;
    idx_t storage;
    LogicalType element;
};
bool unnest_pushdown(LogicalGet &get, const vector<UnnestColumn> &columns);
bool unnest_pushdown_filter(const LogicalGet &get, const Expression &expr);
void unnest_set_projected_subfields(const LogicalGet &get, const vector<size_t> &subfields);

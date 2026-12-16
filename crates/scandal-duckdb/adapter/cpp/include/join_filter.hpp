// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#pragma once

#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

using namespace duckdb;

inline bool DirectJoinKey(const BoundFunctionExpression &fn, const LogicalType &type) {
    const auto &args = fn.GetChildren();
    return args.size() == 1 && args[0]->GetExpressionClass() == ExpressionClass::BOUND_REF &&
           args[0]->Cast<BoundReferenceExpression>().Index() == 0 && args[0]->GetReturnType() == type;
}

// The hash join owns these immutable bitmaps. An expression can outlive the
// pipeline (e.g. in a rewrite cache), so it gets only a unique integer handle.
// Only the currently executing DuckDB scan may resolve its own handles.
struct JoinFilter {
    uint64_t id;
    const PrefixRangeFilter *bitmap;
    LogicalType source;
    LogicalType key;
};

struct JoinScope {
    static thread_local JoinScope *active;
    JoinScope *previous = active;
    const vector<JoinFilter> &filters;
    vector<JoinFilter> *binding;

    explicit JoinScope(const vector<JoinFilter> &filters, vector<JoinFilter> *binding = nullptr)
        : filters(filters), binding(binding) {
        active = this;
    }
    JoinScope(const JoinScope &) = delete;
    ~JoinScope() {
        active = previous;
    }
};

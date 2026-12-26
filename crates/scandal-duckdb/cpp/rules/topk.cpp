// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/topk.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "scan_state.hpp"

#include <cstddef>
#include <cstdint>

extern "C" void duckdb_vx_set_zone_order(void *bind,
                                         const char *column,
                                         size_t column_len,
                                         bool descending,
                                         bool nulls_first,
                                         uint64_t fetch);

namespace duckdb {

namespace {

void ApplyTopKZoneOrder(LogicalTopN &top_n) {
    if (top_n.children.size() != 1 || top_n.orders.empty()) {
        return;
    }
    const auto &primary = top_n.orders[0];
    if (!primary.expression || primary.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
        return;
    }
    const auto &order_col = primary.expression->Cast<BoundColumnRefExpression>();
    if (order_col.Depth() != 0) {
        return;
    }

    auto binding = order_col.Binding();
    auto *child = top_n.children[0].get();
    while (child->children.size() == 1 &&
           (child->type == LogicalOperatorType::LOGICAL_PROJECTION ||
            child->type == LogicalOperatorType::LOGICAL_FILTER)) {
        if (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
            const auto &proj = child->Cast<LogicalProjection>();
            if (binding.table_index == proj.table_index) {
                const idx_t idx = binding.column_index;
                if (idx >= proj.expressions.size() ||
                    proj.expressions[idx]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                    return;
                }
                const auto &inner = proj.expressions[idx]->Cast<BoundColumnRefExpression>();
                if (inner.Depth() != 0) {
                    return;
                }
                binding = inner.Binding();
            }
        }
        child = child->children[0].get();
    }
    if (child->type != LogicalOperatorType::LOGICAL_GET) {
        return;
    }
    auto &get = child->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data) {
        return;
    }
    const auto &columns = get.GetColumnIds();
    if (binding.table_index != get.table_index || binding.column_index >= columns.size() ||
        !columns[binding.column_index].HasPrimaryIndex() ||
        columns[binding.column_index].HasChildren() ||
        IsVirtualColumn(columns[binding.column_index].GetPrimaryIndex())) {
        return;
    }
    const idx_t storage_idx = columns[binding.column_index].GetPrimaryIndex();
    if (storage_idx >= get.names.size()) {
        return;
    }
    const string col_name = get.names[storage_idx].GetIdentifierName();
    if (col_name.empty()) {
        return;
    }
    if (primary.type != OrderType::ASCENDING && primary.type != OrderType::DESCENDING) {
        return;
    }
    if (primary.null_order != OrderByNullType::NULLS_FIRST &&
        primary.null_order != OrderByNullType::NULLS_LAST) {
        return;
    }
    const bool descending = primary.type == OrderType::DESCENDING;
    const bool nulls_first = primary.null_order == OrderByNullType::NULLS_FIRST;
    duckdb_vx_set_zone_order(
        table_scan_ffi_bind(get.bind_data.get()), col_name.data(), col_name.size(), descending, nulls_first,
        top_n.limit + top_n.offset);
}

} // namespace

void plan_topk_zone_order(LogicalOperator &plan) {
    if (plan.type == LogicalOperatorType::LOGICAL_TOP_N) {
        ApplyTopKZoneOrder(plan.Cast<LogicalTopN>());
    }
    for (auto &child : plan.children) {
        plan_topk_zone_order(*child);
    }
}

} // namespace duckdb

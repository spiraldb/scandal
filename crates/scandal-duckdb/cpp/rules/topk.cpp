// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/topk.hpp"
#include "rules/binding_remap.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "scan_state.hpp"

#include <cstddef>
#include <cstdint>

extern "C" bool duckdb_vx_scan_rows(const void *bind);
extern "C" bool duckdb_vx_topn_key(void *bind, const void *expr, bool descending, bool nulls_first,
                                   uint64_t limit, uint64_t offset, size_t ordinal, size_t count);

extern "C" bool duckdb_vx_group_topn_key(void *bind, size_t slot, bool descending, bool nulls_first,
                                         uint64_t limit, uint64_t offset, size_t ordinal);

namespace duckdb {

namespace {

// Only the final merge over a rewritten GET has the group slots saved
// in its bind. Follow aliases, never expressions with host-side errors.
bool GroupOrder(LogicalAggregate &agg, const vector<LogicalProjection *> &projections,
                const vector<BoundOrderByNode> &keys, idx_t limit, idx_t offset) {
    if (agg.children.size() != 1 || agg.children[0]->type != LogicalOperatorType::LOGICAL_GET ||
        agg.grouping_sets.size() > 1 || !agg.grouping_functions.empty() ||
        (!agg.grouping_sets.empty() && agg.grouping_sets[0].size() != agg.groups.size())) return false;
    auto &get = agg.children[0]->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.extra_info.sample_options || has_ordinality(get)) return false;
    for (auto &key : keys) {
        if (key.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) return false;
    }
    for (auto *proj : projections) {
        for (auto &expr : proj->expressions) {
            if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) return false;
        }
    }
    auto bind = table_scan_ffi_bind(get.bind_data.get());
    idx_t n = 0;
    for (auto &key : keys) {
        if ((key.type != OrderType::ASCENDING && key.type != OrderType::DESCENDING) ||
            (key.null_order != OrderByNullType::NULLS_FIRST && key.null_order != OrderByNullType::NULLS_LAST)) break;
        auto binding = key.expression->Cast<BoundColumnRefExpression>().Binding();
        for (auto *proj : projections) {
            if (binding.table_index != proj->table_index || binding.column_index >= proj->expressions.size()) return n != 0;
            binding = proj->expressions[binding.column_index]->Cast<BoundColumnRefExpression>().Binding();
        }
        if (binding.table_index != agg.group_index || binding.column_index >= agg.groups.size()) break;
        auto &group = agg.groups[binding.column_index];
        if (group->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) break;
        auto input = group->Cast<BoundColumnRefExpression>().Binding();
        if (input.table_index != get.table_index || input.column_index >= get.GetColumnIds().size()) break;
        auto &column = get.GetColumnIds()[input.column_index];
        if (!column.HasPrimaryIndex() || column.HasChildren() ||
            !duckdb_vx_group_topn_key(bind, column.GetPrimaryIndex(), key.type == OrderType::DESCENDING,
                                      key.null_order == OrderByNullType::NULLS_FIRST, limit, offset, n)) break;
        n++;
    }
    return n != 0;
}

// Resolve each leading expression through the same chain of projections.
// A remaining filter is a barrier. Before optimization it is still eligible
// for pushdown, so only disable the competing row-id rewrite at that point.
bool ApplyOrder(LogicalOperator &order, const vector<BoundOrderByNode> &keys, idx_t limit, idx_t offset, bool before) {
    if (order.children.size() != 1 || keys.empty()) {
        return false;
    }
    auto *child = order.children[0].get();
    bool residual = false;
    vector<LogicalProjection *> projections;
    while (child->children.size() == 1) {
        if (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
            projections.push_back(&child->Cast<LogicalProjection>());
        } else if (child->type == LogicalOperatorType::LOGICAL_FILTER) {
            residual = true;
        } else {
            break;
        }
        child = child->children[0].get();
    }
    if (!before && !residual && child->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        return GroupOrder(child->Cast<LogicalAggregate>(), projections, keys, limit, offset);
    }
    if (child->type != LogicalOperatorType::LOGICAL_GET) {
        return false;
    }
    auto &get = child->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data) {
        return false;
    }
    auto bind = table_scan_ffi_bind(get.bind_data.get());
    if (!duckdb_vx_scan_rows(bind) || (!before && residual) || get.extra_info.sample_options ||
        get.row_group_order_options || has_ordinality(get)) {
        return false;
    }
    idx_t n = 0;
    for (auto &key : keys) {
        auto expr = key.expression->Copy();
        if (!InlineProjectionRefs(expr, projections.empty() ? nullptr : projections.front(), get, true) || !BuiltinsOnly(*expr)) {
            break;
        }
        if (before) {
            // Keep DuckDB's deferred payload fetch if the leading key cannot
            // be ranked by the scan. Never install a bound before filters settle.
            auto probe = get.bind_data->Copy();
            if (!duckdb_vx_topn_key(table_scan_ffi_bind(probe.get()), expr.get(), false, false,
                                    limit, offset, 0, keys.size())) return false;
            get.function.late_materialization = false;
            return true;
        }
        if ((key.type != OrderType::ASCENDING && key.type != OrderType::DESCENDING) ||
            (key.null_order != OrderByNullType::NULLS_FIRST && key.null_order != OrderByNullType::NULLS_LAST)) {
            break;
        }
        const bool desc = key.type == OrderType::DESCENDING;
        const bool first = key.null_order == OrderByNullType::NULLS_FIRST;
        if (!duckdb_vx_topn_key(bind, expr.get(), desc, first, limit, offset, n, keys.size())) {
            break;
        }
        n++;
    }
    return n != 0;
}

void ApplyLimit(LogicalLimit &op, bool before) {
    if (op.children.size() != 1 || op.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
        (op.offset_val.Type() != LimitNodeType::CONSTANT_VALUE && op.offset_val.Type() != LimitNodeType::UNSET)) {
        return;
    }
    auto *child = op.children[0].get();
    while (child->type == LogicalOperatorType::LOGICAL_PROJECTION && child->children.size() == 1) {
        for (auto &expr : child->Cast<LogicalProjection>().expressions) {
            if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) return;
        }
        child = child->children[0].get();
    }
    if (child->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
        auto &order = child->Cast<LogicalOrder>();
        auto offset = op.offset_val.Type() == LimitNodeType::UNSET ? 0 : op.offset_val.GetConstantValue();
        ApplyOrder(order, order.orders, op.limit_val.GetConstantValue(), offset, before);
    }
}

} // namespace

void plan_topn(LogicalOperator &plan, bool before) {
    if (plan.type == LogicalOperatorType::LOGICAL_LIMIT) {
        ApplyLimit(plan.Cast<LogicalLimit>(), before);
    } else if (plan.type == LogicalOperatorType::LOGICAL_TOP_N) {
        auto &top = plan.Cast<LogicalTopN>();
        if (ApplyOrder(top, top.orders, top.limit, top.offset, before) && !before) {
            top.dynamic_filter.reset();
        }
    }
    for (auto &child : plan.children) {
        plan_topn(*child, before);
    }
}

} // namespace duckdb

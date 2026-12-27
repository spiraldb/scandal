// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/topk.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "scan_state.hpp"

#include <cstddef>
#include <cstdint>

extern "C" bool duckdb_vx_next_rows(const void *bind);
extern "C" bool duckdb_vx_topn_key(void *bind, size_t index, bool descending, bool nulls_first,
                                   uint64_t limit, uint64_t offset, size_t ordinal, size_t count);

extern "C" void duckdb_vx_set_zone_order(void *bind,
                                         const char *column,
                                         size_t column_len,
                                         bool descending,
                                         bool nulls_first,
                                         uint64_t fetch);

namespace duckdb {

namespace {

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
    if (child->type != LogicalOperatorType::LOGICAL_GET) {
        return false;
    }
    auto &get = child->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data) {
        return false;
    }
    auto bind = table_scan_ffi_bind(get.bind_data.get());
    const bool next = duckdb_vx_next_rows(bind);
    if (!next && (before || order.type != LogicalOperatorType::LOGICAL_TOP_N)) {
        return false;
    }
    if (next && ((!before && residual) || get.dynamic_filters ||
        get.table_filters.HasMultiColumnFilters() || get.extra_info.sample_options ||
        get.row_group_order_options || get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY)) {
        return false;
    }
    const auto &columns = get.GetColumnIds();
    idx_t n = 0;
    for (auto &key : keys) {
        auto *expr = key.expression.get();
        for (auto *proj : projections) {
            if (!expr || expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                break;
            }
            auto &ref = expr->Cast<BoundColumnRefExpression>();
            auto binding = ref.Binding();
            if (!next && binding.table_index != proj->table_index) {
                continue;
            }
            if (ref.Depth() != 0 || binding.table_index != proj->table_index ||
                binding.column_index >= proj->expressions.size()) {
                return n != 0;
            }
            expr = proj->expressions[binding.column_index].get();
        }
        if (!expr || expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
            break;
        }
        auto &ref = expr->Cast<BoundColumnRefExpression>();
        auto binding = ref.Binding();
        if (ref.Depth() != 0 || binding.table_index != get.table_index || binding.column_index >= columns.size()) {
            break;
        }
        auto &col = columns[binding.column_index];
        if (!col.HasPrimaryIndex() || col.HasChildren() || IsVirtualColumn(col.GetPrimaryIndex())) {
            break;
        }
        if (before) {
            get.function.late_materialization = false;
            return true;
        }
        if ((key.type != OrderType::ASCENDING && key.type != OrderType::DESCENDING) ||
            (key.null_order != OrderByNullType::NULLS_FIRST && key.null_order != OrderByNullType::NULLS_LAST)) {
            break;
        }
        const bool desc = key.type == OrderType::DESCENDING;
        const bool first = key.null_order == OrderByNullType::NULLS_FIRST;
        const idx_t field = col.GetPrimaryIndex();
        if (!next) {
            // Current Scandal uses only a visit hint. It can cross filters.
            if (field < get.names.size()) {
                const auto &name = get.names[field].GetIdentifierName();
                duckdb_vx_set_zone_order(bind, name.data(), name.size(), desc, first, limit + offset);
            }
            return false;
        }
        if (!duckdb_vx_topn_key(bind, field, desc, first, limit, offset, n, keys.size())) {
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

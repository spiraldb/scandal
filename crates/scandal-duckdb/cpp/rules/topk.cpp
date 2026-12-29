// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/topk.hpp"
#include "rules/binding_remap.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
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

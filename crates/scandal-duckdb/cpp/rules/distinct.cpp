// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/distinct.hpp"
#include "rules/grouped_aggregate.hpp"

#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "scan_state.hpp"
#include "table_function.hpp"

using enum LogicalOperatorType;

namespace duckdb {

bool TryPushdownDistinct(Optimizer &optimizer,
                         LogicalOperatorPtr &op,
                         vector<ColumnRemap> &col_remaps) {
    LogicalDistinct &distinct = op->Cast<LogicalDistinct>();
    if (distinct.distinct_type != DistinctType::DISTINCT || distinct.order_by != nullptr ||
        distinct.distinct_targets.empty() || distinct.children.size() != 1) {
        return false;
    }
    AggregateInput input;
    auto *scan = input.Find(distinct);
    if (!scan) { return false; }
    auto &get = *scan;
    const auto *proj = input.projection;
    const idx_t num_keys = distinct.distinct_targets.size();
    vector<unique_ptr<Expression>> keys;
    keys.reserve(num_keys);
    vector<ColumnBinding> old_get_bindings;

    if (proj != nullptr) {
        if (proj->expressions.size() != num_keys) {
            return false;
        }
        // Require distinct_targets to be a permutation of unique column refs to proj so
        // rewriting get/proj in proj's original slot order preserves every parent binding.
        vector<bool> seen(num_keys, false);
        for (const auto &t : distinct.distinct_targets) {
            if (t->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                return false;
            }
            const auto &col = t->Cast<BoundColumnRefExpression>();
            const auto binding = col.Binding();
            if (col.Depth() != 0 || binding.table_index != proj->table_index ||
                binding.column_index >= num_keys || seen[binding.column_index]) {
                return false;
            }
            seen[binding.column_index] = true;
        }
        for (idx_t i = 0; i < num_keys; ++i) {
            unique_ptr<Expression> cloned = make_uniq<BoundColumnRefExpression>(
                proj->expressions[i]->GetReturnType(), ColumnBinding(proj->table_index, ProjectionIndex(i)));
            if (!InlineProjectionRefs(cloned, proj, get)) {
                return false;
            }
            keys.push_back(std::move(cloned));
        }
    } else {
        if (!get.projection_ids.empty()) {
            return false;
        }
        const auto &columns = get.GetColumnIds();
        vector<bool> seen(columns.size(), false);
        old_get_bindings.reserve(num_keys);
        for (const auto &t : distinct.distinct_targets) {
            if (t->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                return false;
            }
            const auto &col = t->Cast<BoundColumnRefExpression>();
            const auto binding = col.Binding();
            if (col.Depth() != 0 || binding.table_index != get.table_index ||
                binding.column_index >= columns.size() || seen[binding.column_index]) {
                return false;
            }
            seen[binding.column_index] = true;
            old_get_bindings.push_back(binding);
            auto cloned = t->Copy();
            if (!InlineProjectionRefs(cloned, nullptr, get)) {
                return false;
            }
            keys.push_back(std::move(cloned));
        }
    }

    vector<const char *> no_kinds;
    vector<unique_ptr<Expression>> no_exprs;
    if (!grouped_aggregate_pushdown(get, keys, no_kinds, no_exprs, input.start, input.end, input.predicates)) {
        return false;
    }

    get.table_filters.ClearFilters();
    get.function.late_materialization = false;
    get.function.filter_pushdown = false;
    get.function.pushdown_complex_filter = nullptr;
    get.function.statistics = nullptr;
    get.function.statistics_extended = nullptr;
    get.function.get_partition_stats = nullptr;
    auto &column_ids = get.GetMutableColumnIds();
    get.types.resize(num_keys);
    get.returned_types.resize(num_keys);
    column_ids.resize(num_keys);
    vector<Identifier> names(num_keys);
    for (idx_t i = 0; i < num_keys; i++) {
        names[i] = Identifier("k" + std::to_string(i));
        get.types[i] = keys[i]->GetReturnType();
        get.returned_types[i] = keys[i]->GetReturnType();
        column_ids[i] = ColumnIndex {i};
    }
    get.names = std::move(names);
    get.projection_ids.clear();

    if (proj != nullptr) {
        // The keys were constructed in the projection's original slot order.
        get.table_index = proj->table_index;
    } else {
        const TableIndex new_table_index = optimizer.binder.GenerateTableIndex();
        get.table_index = new_table_index;
        for (idx_t i = 0; i < num_keys; i++) {
            const ColumnBinding new_binding(new_table_index, ProjectionIndex(i));
            distinct.distinct_targets[i] =
                make_uniq<BoundColumnRefExpression>(get.types[i], new_binding);
            col_remaps.push_back({old_get_bindings[i], new_binding});
        }
    }
    while (distinct.children[0].get() != scan) {
        auto next = std::move(distinct.children[0]->children[0]);
        distinct.children[0] = std::move(next);
    }
    distinct.ResolveOperatorTypes();
    return true;
}

} // namespace duckdb

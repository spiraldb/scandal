// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/aggregate_pushdown.hpp"

#include "rules/aggregate.hpp"
#include "rules/binding_remap.hpp"
#include "rules/distinct.hpp"
#include "rules/grouped_aggregate.hpp"

using enum LogicalOperatorType;

namespace {

LogicalOperatorPtr WalkPushdown(Optimizer &optimizer,
                                LogicalOperatorPtr plan,
                                vector<ColumnRemap> &col_remaps, bool before_split,
                                const Expression *having = nullptr) {
    // Visit the parent first. Replacing an inner aggregate with a GET must
    // never make an outer aggregate eligible in the same pass.
    if (plan->type == LOGICAL_AGGREGATE_AND_GROUP_BY) {
        if (!TryPushdownGroupedAggregate(optimizer, plan, before_split, having) && !before_split) {
            plan = TryReplaceAggregate(std::move(plan));
        }
    } else if (!before_split && plan->type == LOGICAL_DISTINCT) {
        TryPushdownDistinct(optimizer, plan, col_remaps);
    }
    // Only a direct filter over this merge can describe its complete groups.
    const auto *predicate = plan->type == LOGICAL_FILTER && plan->expressions.size() == 1
                                ? plan->expressions.front().get() : nullptr;
    for (auto &child : plan->children) {
        child = WalkPushdown(optimizer, std::move(child), col_remaps, before_split, predicate);
    }
    return plan;
}

} // namespace

LogicalOperatorPtr TryPushdownAggregateFunctions(Optimizer &optimizer,
                                                 LogicalOperatorPtr plan, bool before_split) {
    vector<ColumnRemap> col_remaps;
    plan = WalkPushdown(optimizer, std::move(plan), col_remaps, before_split);
    if (!col_remaps.empty()) {
        AggBindingRemapper remapper(std::move(col_remaps));
        remapper.Apply(*plan);
    }
    return plan;
}

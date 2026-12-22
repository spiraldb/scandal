// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/aggregate_pushdown.hpp"

#include "rules/aggregate.hpp"
#include "rules/binding_remap.hpp"
#include "rules/distinct.hpp"
#include "rules/grouped_aggregate.hpp"

using enum LogicalOperatorType;

namespace {

LogicalOperatorPtr WalkPushdown(ClientContext &context,
                                Optimizer &optimizer,
                                LogicalOperatorPtr plan,
                                vector<BindingRemap> &remaps,
                                vector<ColumnRemap> &col_remaps) {
    // Visit the parent first. Replacing an inner aggregate with a GET must
    // never make an outer aggregate eligible in the same pass.
    if (plan->type == LOGICAL_AGGREGATE_AND_GROUP_BY) {
        if (!TryPushdownGroupedAggregate(context, optimizer, plan, remaps)) {
            plan = TryReplaceAggregate(context, std::move(plan));
        }
    } else if (plan->type == LOGICAL_DISTINCT) {
        TryPushdownDistinct(optimizer, plan, col_remaps);
    }
    for (auto &child : plan->children) {
        child = WalkPushdown(context, optimizer, std::move(child), remaps, col_remaps);
    }
    return plan;
}

} // namespace

LogicalOperatorPtr TryPushdownAggregateFunctions(ClientContext &context,
                                                 Optimizer &optimizer,
                                                 LogicalOperatorPtr plan) {
    vector<BindingRemap> remaps;
    vector<ColumnRemap> col_remaps;
    plan = WalkPushdown(context, optimizer, std::move(plan), remaps, col_remaps);
    if (!remaps.empty() || !col_remaps.empty()) {
        AggBindingRemapper remapper(std::move(remaps), std::move(col_remaps));
        remapper.Apply(*plan);
    }
    return plan;
}

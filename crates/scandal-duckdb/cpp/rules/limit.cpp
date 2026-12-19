// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/limit.hpp"

#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "scan_state.hpp"

namespace duckdb {

namespace {

void ApplyScanLimit(LogicalLimit &limit, ScanLimitPass pass) {
    if (limit.children.size() != 1 || limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
        return;
    }
    idx_t offset = 0;
    if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
        offset = limit.offset_val.GetConstantValue();
    } else if (limit.offset_val.Type() != LimitNodeType::UNSET) {
        return;
    }

    // Look through filters only when choosing the scan strategy. A filter
    // remaining after optimization must consume as many rows as it needs.
    const bool before = pass == ScanLimitPass::BeforeOptimization;
    auto *child = limit.children[0].get();
    while (child->children.size() == 1 &&
           (child->type == LogicalOperatorType::LOGICAL_PROJECTION ||
            (before && child->type == LogicalOperatorType::LOGICAL_FILTER))) {
        child = child->children[0].get();
    }
    if (child->type != LogicalOperatorType::LOGICAL_GET) {
        return;
    }
    auto &get = child->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.dynamic_filters ||
        get.table_filters.HasMultiColumnFilters() || get.extra_info.sample_options ||
        get.row_group_order_options || get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
        return;
    }

    if (before) {
        // A plain LIMIT can stop in one scan. DuckDB's deferred fetch
        // would scan again to join on row IDs and sort them. Retain that
        // alternative for OFFSET and for ORDER BY / Top-N.
        if (offset == 0) {
            get.function.late_materialization = false;
        }
        return;
    }

    // DuckDB still applies LIMIT and OFFSET. Bound the shared scan's
    // output only after every required predicate has moved into the scan.
    const auto count = limit.limit_val.GetConstantValue();
    if (count < DConstants::INVALID_INDEX - offset) {
        const idx_t estimated = get.has_estimated_cardinality ? get.estimated_cardinality : 0;
        set_table_scan_limit(get.bind_data.get(), count + offset, estimated);
    }
}

} // namespace

void plan_table_scan_limits(LogicalOperator &plan, ScanLimitPass pass) {
    if (plan.type == LogicalOperatorType::LOGICAL_LIMIT) {
        ApplyScanLimit(plan.Cast<LogicalLimit>(), pass);
    }
    for (auto &child : plan.children) {
        plan_table_scan_limits(*child, pass);
    }
}

} // namespace duckdb

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/limit.hpp"

#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "scan_state.hpp"

extern "C" bool duckdb_vx_scan_rows(const void *bind);
extern "C" bool duckdb_vx_exact_limit(const void *bind);

namespace duckdb {

namespace {

bool ApplyScanLimit(LogicalLimit &limit, ScanLimitPass pass) {
    if (limit.children.size() != 1 || limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
        return false;
    }
    idx_t offset = 0;
    if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
        offset = limit.offset_val.GetConstantValue();
    } else if (limit.offset_val.Type() != LimitNodeType::UNSET) {
        return false;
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
        return false;
    }
    auto &get = child->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.extra_info.sample_options ||
        get.row_group_order_options || has_ordinality(get)) {
        return false;
    }

    if (before) {
        // A plain LIMIT can stop in one scan. DuckDB's deferred fetch
        // would scan again to join on row IDs and sort them. Retain that
        // alternative for OFFSET and for ORDER BY / Top-N.
        if (offset == 0) {
            get.function.late_materialization = false;
        }
        return false;
    }

    // Only a scan counting exact survivors can replace the host LIMIT.
    // Keep the operator for OFFSET or any hint the host may need to recheck.
    const auto count = limit.limit_val.GetConstantValue();
    if (count < DConstants::INVALID_INDEX - offset && duckdb_vx_scan_rows(table_scan_ffi_bind(get.bind_data.get()))) {
        set_table_scan_limit(get.bind_data.get(), count + offset);
        return offset == 0 && !get.dynamic_filters && !get.table_filters.HasFilters() &&
               duckdb_vx_exact_limit(table_scan_ffi_bind(get.bind_data.get()));
    }
    return false;
}

} // namespace

void plan_table_scan_limits(unique_ptr<LogicalOperator> &plan, ScanLimitPass pass) {
    if (plan->type == LogicalOperatorType::LOGICAL_LIMIT && ApplyScanLimit(plan->Cast<LogicalLimit>(), pass)) {
        auto child = std::move(plan->children[0]);
        plan = std::move(child);
    }
    for (auto &child : plan->children) {
        plan_table_scan_limits(child, pass);
    }
}

} // namespace duckdb

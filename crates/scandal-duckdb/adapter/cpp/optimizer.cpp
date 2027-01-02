// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "rules/aggregate_pushdown.hpp"
#include "rules/binding_remap.hpp"
#include "rules/grouped_aggregate.hpp"
#include "rules/limit.hpp"
#include "rules/topk.hpp"
#include "rules/unnest.hpp"
#include "scan_state.hpp"
#include "spatial_overrides.hpp"
#include "table_function.h"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/optimizer/optimizer.hpp"

using namespace duckdb;

static void PushAggregates(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan, bool before_split) {
    bool enabled = true;
    input.context.TryGetCurrentSetting(Identifier("scandal_aggregate_pushdown"), enabled);
    if (enabled) {
        plan = TryPushdownAggregateFunctions(input.optimizer, std::move(plan), before_split);
    }
}

static void PreOptimizeScan(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
    plan_position_joins(input.optimizer.binder, plan, plan);
    plan_table_scan_limits(plan, ScanLimitPass::BeforeOptimization);
    plan_topn(*plan, true);
    RestoreSpatialOverrides(input.context, *plan);
    // DuckDB turns mixed DISTINCT into a shared CTE before the post pass.
    PushAggregates(input, plan, true);
}

static void OptimizeScan(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
    PushAggregates(input, plan, false);
    plan = TryPushdownUnnest(std::move(plan));
    plan_topn(*plan, false);
    plan_table_scan_limits(plan, ScanLimitPass::AfterOptimization);
    reuse_filter_outputs(plan);
    plan_projections(*plan);
}

extern "C" duckdb_state duckdb_vx_optimizer_extension_register(duckdb_database ffi_db) {
    const auto &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    auto &db = *wrapper.database->instance;
    try {
        auto &config = DBConfig::GetConfig(db);
        const Identifier option("scandal_aggregate_pushdown");
        if (config.HasExtensionOption(option)) {
            return DuckDBSuccess;
        }
        RegisterMergeAggregates(db);
        OptimizerExtension::Register(config, {OptimizeScan, PreOptimizeScan, {}});
        config.AddExtensionOption(option, "Push aggregates into ScanDAL scans", LogicalType::BOOLEAN,
                                  Value::BOOLEAN(true));
    } catch (const std::exception &e) {
        DUCKDB_LOG_ERROR(db, "Failed to register ScanDAL optimizer: " + ErrorData(e).Message());
        return DuckDBError;
    }
    return DuckDBSuccess;
}

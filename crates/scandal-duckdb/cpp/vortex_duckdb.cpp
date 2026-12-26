// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "rules/aggregate_pushdown.hpp"
#include "rules/limit.hpp"
#include "rules/grouped_aggregate.hpp"
#include "rules/topk.hpp"
#include "rules/unnest.hpp"
#include "extension.h"
#include "error.hpp"
#include "spatial_overrides.hpp"
#include "scan_state.hpp"
#include "vortex_duckdb.h"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include <cstring>
#include <new>
#include <string>

using namespace duckdb;

static unique_ptr<TableRef> VortexScanReplacement(ClientContext &context,
                                                  ReplacementScanInput &input,
                                                  optional_ptr<ReplacementScanData>) {
    auto table_name = ReplacementScan::GetFullPath(input);
    if (!ReplacementScan::CanReplace(table_name, {"vortex"})) {
        return nullptr;
    }
    auto table_function = make_uniq<TableFunctionRef>();

    vector<unique_ptr<ParsedExpression>> children(1);
    children[0] = ConstantExpression::String(table_name);
    table_function->function = make_uniq<FunctionExpression>("read_vortex", std::move(children));

    if (!FileSystem::HasGlob(table_name)) {
        auto &fs = FileSystem::GetFileSystem(context);
        table_function->alias = Identifier(fs.ExtractBaseName(table_name));
    }

    return table_function;
}

extern "C" duckdb_state duckdb_vx_register_scan_replacement(duckdb_database duckdb_database) {
    if (!duckdb_database) {
        return DuckDBError;
    }

    auto wrapper = reinterpret_cast<DatabaseWrapper *>(duckdb_database);
    if (!wrapper) {
        return DuckDBError;
    }

    auto &config = DBConfig::GetConfig(*wrapper->database->instance);
    config.replacement_scans.emplace_back(VortexScanReplacement);

    return DuckDBSuccess;
}

// buffer_ptr is shared_ptr, two pointers long, but duckdb_vx_reusable_dict is
// one pointer long, so we need a wrapper.
static void VortexOptimizeFunction(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
    // Match before any reduction or UNNEST can be replaced by a scan.
    plan_table_scan_limits(*plan, ScanLimitPass::AfterOptimization);
    bool aggregates = true;
    input.context.TryGetCurrentSetting(Identifier("scandal_aggregate_pushdown"), aggregates);
    if (aggregates) {
        plan = TryPushdownAggregateFunctions(input.context, input.optimizer, std::move(plan));
    }
    plan = TryPushdownUnnest(input.context, std::move(plan));
    plan_topk_zone_order(*plan);
}

static void VortexPreOptimizeFunction(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
    plan_table_scan_limits(*plan, ScanLimitPass::BeforeOptimization);
    RestoreSpatialOverrides(input.context, *plan);
    // DuckDB turns mixed DISTINCT into a shared CTE before the post pass.
    bool aggregates = true;
    input.context.TryGetCurrentSetting(Identifier("scandal_aggregate_pushdown"), aggregates);
    if (aggregates) {
        plan = TryPushdownAggregateFunctions(input.context, input.optimizer, std::move(plan), true);
    }
}

struct VortexOptimizerExtension final : OptimizerExtension {
    inline VortexOptimizerExtension()
        : OptimizerExtension(VortexOptimizeFunction, VortexPreOptimizeFunction, {}) {
    }
};

extern "C" duckdb_state duckdb_vx_optimizer_extension_register(duckdb_database ffi_db) {
    D_ASSERT(ffi_db);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;
    try {
        auto &config = DBConfig::GetConfig(db);
        const Identifier option("scandal_aggregate_pushdown");
        if (!config.HasExtensionOption(option)) {
            config.AddExtensionOption(option, "Push aggregates into Scandal scans", LogicalType::BOOLEAN,
                                      Value::BOOLEAN(true));
        }
        const Identifier owner("scandal_next_owner");
        if (!config.HasExtensionOption(owner)) {
            config.AddExtensionOption(owner, "Run next_* scans on the new engine", LogicalType::BOOLEAN,
                                      Value::BOOLEAN(false));
        }
        const Identifier cursor("scandal_next_cursor");
        if (!config.HasExtensionOption(cursor)) {
            config.AddExtensionOption(cursor, "Run next_* scans on the cursor (takes precedence over owner)",
                                      LogicalType::BOOLEAN, Value::BOOLEAN(false));
        }
        RegisterAverageFinalizer(*wrapper.database->instance);
        config.GetCallbackManager().Register(VortexOptimizerExtension());
    } catch (const std::exception &e) {
        ErrorData data(e);
        DUCKDB_LOG_ERROR(db, "Failed to create Vortex optimizer extension:\t" + data.Message());
        return DuckDBError;
    }
    return DuckDBSuccess;
}

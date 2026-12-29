// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

enum class ScanLimitPass { BeforeOptimization, AfterOptimization };

void plan_table_scan_limits(unique_ptr<LogicalOperator> &plan, ScanLimitPass pass);

} // namespace duckdb

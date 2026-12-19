// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

// Pass an advisory ZoneRankingHint from LOGICAL_TOP_N down to a Scandal table scan.
void plan_topk_zone_order(LogicalOperator &plan);

} // namespace duckdb

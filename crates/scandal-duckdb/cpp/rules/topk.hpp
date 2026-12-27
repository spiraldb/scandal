// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

void plan_topn(LogicalOperator &plan, bool before);

} // namespace duckdb

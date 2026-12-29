// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

using namespace duckdb;

using LogicalOperatorPtr = unique_ptr<LogicalOperator>;

// Push ungrouped and grouped/DISTINCT/COUNT(DISTINCT) aggregates through a scan
// or a direct projection over it.
LogicalOperatorPtr TryPushdownAggregateFunctions(ClientContext &context,
                                                 Optimizer &optimizer,
                                                 LogicalOperatorPtr plan, bool before_split = false);

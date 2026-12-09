// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once
#include "duckdb/optimizer/optimizer_extension.hpp"

using namespace duckdb;

using LogicalOperatorPtr = unique_ptr<LogicalOperator>;

// Push LOGICAL_UNNEST over a vortex_scan LOGICAL_GET into the scan (v3+opt only).
LogicalOperatorPtr TryPushdownUnnest(ClientContext &context, LogicalOperatorPtr plan);
